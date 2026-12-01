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

//! M6: stripe-clustered docs layout for passthrough writes.
//!
//! The M5 A/B caught the passthrough docs blob defeating projected ranged
//! reads: `TableStrategy` emits one flat leaf per (pushed chunk, column) in
//! PUSH order, so a merged file interleaves every column's tiny leaves at
//! the pushed-chunk stride (~0.7 MiB on the bench corpus). vortex's
//! object-storage coalescer bridges gaps ≤1 MiB, so a 2-column projection
//! whose true bytes were ~45 MB fetched the ENTIRE 2.4 GB docs blob in
//! 16 MiB spans (146 fetches), and a needle selection paid one round trip
//! per surviving chunk (1600 GETs). First-encode files do not have the
//! problem: vortex's default write pipeline buffers per column and lands
//! each column's segments in contiguous multi-MB runs.
//!
//! [`ClusteredDocsStrategy`] restores that property on the passthrough path
//! without decoding what it copies:
//!
//! - **Stripes**: physical segment order is [`SequenceId`] order (the file sink collapses ids
//!   before appending), so the strategy mints ids as `[stripe, column, chunk]` — within each
//!   ~[`STRIPE_BYTES`]-of-output stripe, every column's leaves land CONTIGUOUS (column 0's run,
//!   then column 1's, ...). A projected read then touches one byte run per column per stripe;
//!   unprojected columns sit between the runs as skippable >1 MiB gaps, and selection-driven
//!   fetches inside a run coalesce into single round trips. Fetch count scales as O(projected
//!   columns × blob_bytes / STRIPE_BYTES). Stripe size is measured in OUTPUT bytes, estimated
//!   online: passthrough chunks count at face value, decoded chunks at the compression ratio
//!   observed so far (starting conservative at 1/4), so parked memory stays ~one stripe of
//!   compressed segments regardless of schema.
//! - **Decoded-run coalescing**: per column, consecutive DECODED-family chunks (re-encoded merge
//!   runs, plus the slice-guard canonicalizations of narrow columns — see
//!   `container::scan_blob_encoded_chunks`) are concatenated up to [`COALESCE_MAX_ROWS`] rows /
//!   [`COALESCE_MAX_BYTES`] decoded bytes and compressed ONCE. This recovers the coarse per-column
//!   chunks first-encode files get from vortex's repartitioner (the M5 in-memory scan decoded 3640
//!   batches where the baseline decoded 233) at no extra decode cost: those chunks were already
//!   being recompressed one-by-one. Chunks that arrive ENCODED (`_source` passthrough,
//!   self-contained slices) are never touched — copying them without decode is the point of the
//!   path.
//!
//! Work is spawned EAGERLY: each finalized chunk concatenates/compresses on
//! the session's CPU pool as soon as it exists, and only the ordered sink
//! emission waits on the stripe's sequence ids. In-flight memory is the
//! open coalescing runs (≤ [`COALESCE_MAX_BYTES`] × columns) plus roughly
//! one stripe of compressed bytes parked for ordering.
//!
//! The layout TREE is unchanged (struct → chunked-per-column → flat
//! leaves), so readers need no changes; only physical segment order and
//! per-column chunk granularity differ. The o2 zone table / stats blob keep
//! the pushed-chunk axis and are unaffected.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use async_trait::async_trait;
use futures::StreamExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use vortex::{
    array::{
        ArrayRef, Canonical, IntoArray, VortexSessionExecute,
        arrays::{ChunkedArray, StructArray, struct_::StructArraySlotsExt},
    },
    dtype::DType,
    error::{VortexResult, vortex_bail, vortex_err},
    io::{runtime::Handle, session::RuntimeSessionExt},
    layout::{
        LayoutChildren, LayoutRef, LayoutStrategy, LayoutWriterContext,
        layouts::{chunked::ChunkedLayout, compressed::CompressorPlugin, struct_::StructLayout},
        segments::SegmentSinkRef,
        sequence::{
            SendableSequentialStream, SequenceId, SequencePointer, SequentialStreamAdapter,
            SequentialStreamExt,
        },
    },
    session::VortexSession,
};

use crate::{
    container::is_decoded_root,
    flat::BufferBoundedFlatStrategy,
    sparse_runs::{SparseColumn, SparseRun},
};

/// Stripe budget in estimated OUTPUT bytes: how much compressed data is
/// grouped into one column-major byte cluster. Larger stripes mean fewer,
/// larger per-column runs (fewer ranged GETs per projected column) at the
/// cost of up to ~one stripe of compressed segments parked in RAM awaiting
/// ordered emission. 160 MiB keeps a 2.4 GB bench blob at ~15 stripes
/// (≈2 GETs per 2-column projection per stripe → tens of fetches, order
/// parity with the v1 baseline's ~20).
pub(crate) const STRIPE_BYTES: u64 = 160 << 20;

/// Compression-ratio prior for decoded chunks before any measurement (and
/// its floor): stripe estimation starts conservative so the first stripe
/// errs small, then converges on the observed ratio.
const RATIO_PRIOR: f64 = 0.25;
const RATIO_FLOOR: f64 = 1.0 / 32.0;

/// Coalescing caps for consecutive coalescible chunks of one column
/// (whichever binds first). 128Ki rows matches the coarse per-column chunks
/// vortex's default pipeline produces for narrow columns; the 4 MiB decoded
/// cap keeps fat text columns (a re-encoded `_source` run) near their
/// pushed granularity so point reads keep a bounded decompression unit.
pub(crate) const COALESCE_MAX_ROWS: usize = 128 * 1024;
pub(crate) const COALESCE_MAX_BYTES: u64 = 4 << 20;

/// ENCODED chunks at or below this size also join coalescing runs (the
/// concat canonicalization decodes them — trivial at this size — and the
/// run recompresses as one). Without this, a column whose slices are
/// SELF-CONTAINED (e.g. `_timestamp` sequence encodings, which the slice
/// guard rightly passes through) keeps one tiny leaf per pushed chunk;
/// those fine boundaries then pin the scan's output-batch grid, and every
/// COARSE column pays a partial re-decode per tiny slice (the M6 probe
/// measured ~3x wall on a 2-column scan from exactly this). Real
/// passthrough payloads (`_source` at hundreds of KB per chunk) sit far
/// above the threshold and are never decoded.
pub(crate) const COALESCE_MAX_ENCODED_BYTES: u64 = 16 * 1024;

/// Writer-wide residency budget, in RESIDENT decoded bytes, for the open
/// coalescing runs of ALL columns together. Every pushed struct chunk adds
/// one window to every column, so the per-column caps above bound each run
/// but not their sum: a 2,400-column logs union filling 128Ki-row runs in
/// lockstep held ~3 GB of canonical windows (16 B/row string views alone),
/// and since every column crosses its row cap on the same struct chunk the
/// close was a storm of ~1,500 concat tasks holding another ~3 GB while the
/// CPU pool drained them — three such merges OOMKilled 60 GiB compactors
/// (2026-09-24). When the pending sum crosses this budget every run holding
/// at least a 1/(4n) share of it closes at the same row boundary (equal
/// rows per leaf, so dictionary-friendly columns keep runs as long as any
/// other), sparse columns below that floor keep coalescing to their caps,
/// and since the exempt runs sum to at most a quarter of the budget a close
/// always frees the rest. Closes are admitted through
/// [`INFLIGHT_TOTAL_BYTES`], so the storm drains at the pool's pace.
pub(crate) const COALESCE_TOTAL_BYTES: u64 = 512 << 20;

/// Writer-wide admission budget for estimated canonical bytes plus resident
/// input bytes of closed runs waiting for (or inside) concat+compress. Released
/// only after constant scalars have been detached from canonical allocations.
/// This is not an RSS cap: compressor scratch, pending runs and ordered output
/// are separate, and a single oversized work is allowed to proceed alone.
pub(crate) const INFLIGHT_TOTAL_BYTES: u64 = 512 << 20;

/// [`INFLIGHT_TOTAL_BYTES`] is accounted in permits of this many bytes.
const INFLIGHT_UNIT: u64 = crate::merge_budget::UNIT;

/// Writer-wide cap on the resident bytes of all open sparse runs (see
/// [`crate::sparse_runs`]). A run holds only non-null values, so the sum is
/// normally a few MiB; when long values push it over this cap, every run
/// holding at least a 1/(4n) share is written at the current row boundary.
pub(crate) const SPARSE_TOTAL_BYTES: u64 = 64 << 20;
/// Aligned chunks ([`ClusteredDocsStrategy::with_aligned_chunks`]): a column
/// closes its run at a grid boundary only once the run holds this many
/// decoded bytes — the minimum block size of vortex's default write
/// strategy (`data_block_target_bytes`). Without it every column writes one
/// leaf per grid cell: 206 dense columns of a 12-cell logs file became 2,396
/// leaves instead of 222, 12% more bytes and 60-78% more encode CPU.
pub(crate) const ALIGNED_MIN_BYTES: u64 = 1 << 20;

/// In-memory [`LayoutChildren`] over an owned child vec (vortex's own
/// `OwnedLayoutChildren` is crate-private).
#[derive(Clone)]
struct OwnedChildren(Vec<LayoutRef>);

impl LayoutChildren for OwnedChildren {
    fn to_arc(&self) -> Arc<dyn LayoutChildren> {
        Arc::new(self.clone())
    }

    fn child(&self, idx: usize, dtype: &DType) -> VortexResult<LayoutRef> {
        let Some(child) = self.0.get(idx) else {
            vortex_bail!("child index out of bounds: {idx} of {}", self.0.len());
        };
        if child.dtype() != dtype {
            vortex_bail!("child dtype mismatch: {} != {dtype}", child.dtype());
        }
        Ok(Arc::clone(child))
    }

    fn child_row_count(&self, idx: usize) -> u64 {
        self.0[idx].row_count()
    }

    fn nchildren(&self) -> usize {
        self.0.len()
    }
}

/// Column-major-per-stripe struct layout strategy for the docs blob
/// passthrough write (see the module docs). `compressor` is the
/// compress-or-pass plugin from
/// [`crate::container::docs_passthrough_strategy`]; leaves are written by a
/// [`BufferBoundedFlatStrategy`] that enforces the recursive wire-buffer limit
/// before delegating to the flat writer (no chunk statistics — computing them
/// on encoded chunks would decode them; readers fail open, the o2 footer
/// carries the pruning metadata).
pub(crate) struct ClusteredDocsStrategy {
    compressor: Arc<dyn CompressorPlugin>,
    flat: BufferBoundedFlatStrategy,
    stripe_bytes: u64,
    coalesce_max_rows: usize,
    coalesce_max_bytes: u64,
    coalesce_total_bytes: u64,
    inflight_total_bytes: u64,
    /// Runs close only at the boundaries of pushed chunks that all columns
    /// share (see [`Self::with_aligned_chunks`]).
    aligned: bool,
}
impl ClusteredDocsStrategy {
    pub(crate) fn new<C: CompressorPlugin>(compressor: C) -> Self {
        Self {
            compressor: Arc::new(compressor),
            flat: BufferBoundedFlatStrategy::default(),
            stripe_bytes: STRIPE_BYTES,
            coalesce_max_rows: COALESCE_MAX_ROWS,
            coalesce_max_bytes: COALESCE_MAX_BYTES,
            coalesce_total_bytes: COALESCE_TOTAL_BYTES,
            inflight_total_bytes: INFLIGHT_TOTAL_BYTES,
            aligned: false,
        }
    }
    /// Treat every pushed chunk as one cell of a row grid shared by all
    /// columns, and close a column's run only at a cell boundary, once the
    /// run holds [`ALIGNED_MIN_BYTES`]. The caller pushes cells of equal row
    /// counts (the docs encoder regroups its batches to the writer's
    /// rows-per-chunk).
    ///
    /// Without it every column closes its run by its own row and byte caps,
    /// at whichever pushed chunk the cap is crossed, and the encoder slices
    /// each batch separately, leaving a short chunk at the end of each. A
    /// scan cuts its output at every chunk boundary of every column it
    /// reads and decodes a column's chunk again for each piece inside it
    /// (vortex slices the encoded leaf per split), so boundaries that do
    /// not coincide cost decode work: all 2,602 columns of a 78 k-row logs
    /// file came back in 19 pieces instead of 11. A merge has to accept
    /// that, because it copies encoded chunks as they are. A first write of
    /// fresh rows has no chunks to preserve. Runs of equal constants and
    /// sparse runs still span cells.
    pub(crate) fn with_aligned_chunks(mut self, aligned: bool) -> Self {
        self.aligned = aligned;
        self
    }

    /// Test hook: shrink the stripe/coalesce budgets so small fixtures
    /// exercise multi-stripe layouts and run coalescing.
    #[cfg(test)]
    pub(crate) fn with_budgets(
        mut self,
        stripe_bytes: u64,
        coalesce_max_rows: usize,
        coalesce_max_bytes: u64,
    ) -> Self {
        self.stripe_bytes = stripe_bytes;
        self.coalesce_max_rows = coalesce_max_rows;
        self.coalesce_max_bytes = coalesce_max_bytes;
        self
    }

    /// The writer-wide pending ([`COALESCE_TOTAL_BYTES`]) and in-flight
    /// ([`INFLIGHT_TOTAL_BYTES`]) residency budgets, in bytes.
    pub(crate) fn with_resident_budgets(
        mut self,
        coalesce_total_bytes: u64,
        inflight_total_bytes: u64,
    ) -> Self {
        self.coalesce_total_bytes = coalesce_total_bytes;
        self.inflight_total_bytes = inflight_total_bytes;
        self
    }
}

/// One finalized column chunk headed for its own flat leaf.
///
/// `decoded_raw` is the AS-PUSHED nbytes sum of the decoded-family chunks
/// behind this work (`None`/`0` = encoded verbatim) — the
/// [`OutputRatio`] observation input. Captured at push time because the
/// resident arrays may since have been COMPACTED (M25): the ratio (and with
/// it the stripe cadence, hence the emitted leaf boundaries) must keep
/// seeing the exact byte stream the un-compacted writer saw.
enum ChunkWork {
    /// Written as-is (an encoded passthrough chunk, or a lone decoded chunk
    /// the compressor encodes).
    Ready(ArrayRef, Option<u64>),
    /// ≥2 decoded-family chunks of one column, concatenated (and thereby
    /// canonicalized) on the CPU pool before compression.
    Concat(Vec<ArrayRef>, u64),
    /// The accumulated run of a nearly empty column, encoded on the CPU pool.
    Sparse(SparseRun),
}

/// Row storage of a canonical array, before variable payload bytes. Saturating
/// arithmetic makes an unrepresentable estimate request the whole budget rather
/// than wrap to a tiny charge. Variable/nested payload is covered only by the
/// resident input allowance; this is an estimate, not a decoder allocation cap.
fn canonical_row_bytes(dtype: &DType, rows: u64) -> u64 {
    let values = match dtype {
        DType::Null => return 0,
        DType::Bool(_) => rows.div_ceil(8),
        DType::Primitive(ptype, _) => rows.saturating_mul(ptype.byte_width() as u64),
        DType::Decimal(decimal, _) => {
            rows.saturating_mul(decimal.canonical_values_type().byte_width() as u64)
        }
        DType::Utf8(_) | DType::Binary(_) => rows.saturating_mul(16),
        DType::Struct(fields, _) => fields.fields().fold(0u64, |sum, field| {
            sum.saturating_add(canonical_row_bytes(&field, rows))
        }),
        DType::FixedSizeList(element, size, _) => {
            canonical_row_bytes(element, rows.saturating_mul(u64::from(*size)))
        }
        DType::Extension(ext) => return canonical_row_bytes(ext.storage_dtype(), rows),
        // ListView offsets/sizes, union tags/offsets and variant views. The
        // element count cannot in general be inferred from the outer row count.
        DType::List(..) | DType::Map(..) | DType::Union(..) | DType::Variant(..) => {
            rows.saturating_mul(16)
        }
    };
    values.saturating_add(if dtype.is_nullable() {
        rows.div_ceil(8)
    } else {
        0
    })
}

impl ChunkWork {
    fn admission_bytes(&self, dtype: &DType, resident: u64) -> u64 {
        let rows = match self {
            // Encoded passthrough leaves do not expand. Equal constants also
            // stay constant, but a decoded constant may be canonicalized by a
            // compressor, so it is conservatively charged by row count.
            Self::Ready(chunk, _) if !is_decoded_root(chunk) => return resident,
            Self::Sparse(run) => return crate::sparse_runs::admission_bytes(run),
            Self::Ready(chunk, _) => chunk.len() as u64,
            Self::Concat(parts, _) => parts
                .iter()
                .fold(0u64, |rows, part| rows.saturating_add(part.len() as u64)),
        };
        // Source parts coexist with the destination during concatenation. For
        // strings this also allows for their payload, not only 16-byte views.
        resident
            .saturating_add(canonical_row_bytes(dtype, rows))
            .saturating_add(crate::docs_compression::scratch_bytes(
                dtype, rows, resident,
            ))
    }
}

/// Resolve a slice-guard obligation under the same process admission as leaf
/// compression. The caller must transfer the result to pending/leaf accounting
/// and drop this permit BEFORE submitting a leaf (no recursive acquisition).
async fn resolve_column(
    field: &ArrayRef,
    canonicalizer: &mut crate::slice_canonical::SliceCanonicalizer,
    exec: &mut vortex::array::ExecutionCtx,
    budget: &crate::merge_budget::MergeBudget,
) -> VortexResult<(ArrayRef, Option<OwnedSemaphorePermit>)> {
    let Some(source) = crate::deferred_canonical::DeferredCanonical::source(field) else {
        return Ok((field.clone(), None));
    };
    let bytes = source
        .nbytes()
        .saturating_add(canonical_row_bytes(source.dtype(), source.len() as u64));
    let permit = budget.acquire(bytes).await?;
    let canonical = canonicalizer.canonicalize(source.clone(), exec)?;
    Ok((canonical, Some(permit)))
}

/// Canonical bytes one window may hold resolved ahead of the column loop.
/// The loop consumes columns in schema order, so this bounds what waits
/// outside the pending/leaf accounting; one oversized column still proceeds.
const PREFETCH_AHEAD_BYTES: u64 = 64 << 20;

type CanonicalTask = vortex::io::runtime::Task<VortexResult<ArrayRef>>;

/// Resolves the slice-guard obligations of one window on the CPU pool, ahead
/// of the column loop, instead of one after another on the stream task.
///
/// Only columns whose routing is already decided are taken: a deferred
/// source that is not an all-null constant (those share one materialization
/// through [`crate::slice_canonical::SliceCanonicalizer`]) and that cannot
/// enter a sparse run. Each job holds its admission from the process budget
/// while it runs and releases it when the canonical array exists, so the
/// loop never waits on a permit this window still owns.
struct WindowPrefetch {
    candidates: Vec<(usize, ArrayRef, u64)>,
    next: usize,
    tasks: Vec<Option<(CanonicalTask, u64)>>,
    ahead_bytes: u64,
}

impl WindowPrefetch {
    fn new<'a>(
        fields: impl ExactSizeIterator<Item = &'a ArrayRef>,
        sparse: &[Option<SparseColumn>],
    ) -> Self {
        let nfields = fields.len();
        let mut candidates = Vec::new();
        for (index, field) in fields.enumerate() {
            let Some(source) = crate::deferred_canonical::DeferredCanonical::source(field) else {
                continue;
            };
            if source.as_constant().is_some_and(|scalar| scalar.is_null()) {
                continue;
            }
            if sparse[index]
                .as_ref()
                .is_some_and(|state| !state.is_dense())
            {
                continue;
            }
            let bytes = source
                .nbytes()
                .saturating_add(canonical_row_bytes(source.dtype(), source.len() as u64));
            candidates.push((index, source.clone(), bytes));
        }
        Self {
            candidates,
            next: 0,
            tasks: (0..nfields).map(|_| None).collect(),
            ahead_bytes: 0,
        }
    }

    /// Start jobs, in column order, while the unconsumed ones stay within
    /// [`PREFETCH_AHEAD_BYTES`].
    async fn launch(
        &mut self,
        handle: &Handle,
        session: &VortexSession,
        budget: &crate::merge_budget::MergeBudget,
    ) -> VortexResult<()> {
        while let Some((index, source, bytes)) = self.candidates.get(self.next) {
            let (index, bytes) = (*index, *bytes);
            if self.ahead_bytes > 0 && self.ahead_bytes.saturating_add(bytes) > PREFETCH_AHEAD_BYTES
            {
                break;
            }
            let source = source.clone();
            let permit = budget.acquire(bytes).await?;
            let session = session.clone();
            let task = handle.spawn_cpu(move || -> VortexResult<ArrayRef> {
                let _permit = permit;
                let mut exec = session.create_execution_ctx();
                Ok(source.execute::<Canonical>(&mut exec)?.into_array())
            });
            self.tasks[index] = Some((task, bytes));
            self.ahead_bytes = self.ahead_bytes.saturating_add(bytes);
            self.next += 1;
        }
        Ok(())
    }

    /// The canonical column of `index`, when a job was started for it.
    async fn take(&mut self, index: usize) -> Option<VortexResult<ArrayRef>> {
        let (task, bytes) = self.tasks[index].take()?;
        let canonical = task.await;
        self.ahead_bytes -= bytes;
        Some(canonical)
    }
}

fn admission_units(bytes: u64, capacity_units: u64) -> u32 {
    bytes.div_ceil(INFLIGHT_UNIT).clamp(1, capacity_units) as u32
}

/// Per-column open coalescing run. Each pending entry carries its AS-PUSHED
/// nbytes and decoded-ness snapshot — the resident array may since have been
/// compacted, and the [`OutputRatio`] observation must keep seeing the exact
/// byte stream the un-compacted writer saw (single decoded chunks observe
/// their pushed nbytes; multi-part runs observe the parts' sum; encoded
/// singles observe nothing — the pre-M25 semantics verbatim).
#[derive(Default)]
struct ColumnState {
    pending: Vec<(ArrayRef, u64, bool)>,
    pending_rows: usize,
    pending_bytes: u64,
    /// RESIDENT bytes of the run's non-constant parts (post-compaction
    /// nbytes) — the writer-wide [`COALESCE_TOTAL_BYTES`] input. Constants
    /// hold no buffers and merge into one constant at close, so they never
    /// count here.
    pending_decoded_bytes: u64,
}

impl ColumnState {
    /// Close the run: the work plus its resident input bytes. Admission adds
    /// the canonical expansion estimate without changing run boundaries.
    fn take_pending(&mut self) -> Option<(ChunkWork, u64)> {
        self.pending_rows = 0;
        self.pending_bytes = 0;
        let resident = std::mem::take(&mut self.pending_decoded_bytes);
        match self.pending.len() {
            0 => None,
            1 => {
                let (chunk, raw, decoded) = self.pending.pop().expect("len 1");
                Some((ChunkWork::Ready(chunk, decoded.then_some(raw)), resident))
            }
            _ => {
                let parts = std::mem::take(&mut self.pending);
                let raw: u64 = parts.iter().map(|(_, raw, _)| raw).sum();
                if let Some(constant) = merge_constant_run(&parts) {
                    // a run of equal constants (the widen plan's null
                    // synthesis for a column an input lacks) is one longer
                    // constant — never materialized row by row
                    return Some((ChunkWork::Ready(constant, Some(raw)), resident));
                }
                let work =
                    ChunkWork::Concat(parts.into_iter().map(|(chunk, ..)| chunk).collect(), raw);
                Some((work, resident))
            }
        }
    }

    /// Queue one column chunk; returns up to two finalized works (a closed
    /// run and/or the chunk itself), in row order.
    ///
    /// M25: routing keys on the chunk's ROOT ([`is_decoded_root`]) — a
    /// decoded root over encoded descendants is a freshly decoded window
    /// borrowing input buffers (the sliced-dict canonical shape), NOT a
    /// verbatim copy; it must coalesce + recompress like any decoded chunk.
    /// Decoded chunks above [`COMPACT_MIN_BYTES`] are COMPACTED into owned
    /// minimal buffers before they sit in the run: the accounting keeps the
    /// as-pushed nbytes (identical run boundaries, identical bytes out), but
    /// the RESIDENT set drops from the materialized decode form (16 B/row
    /// views + borrowed buffers x every mid-run window x every column) to
    /// the true value bytes — the width-scaled heal-arm mass M25 measured.
    fn push(
        &mut self,
        chunk: ArrayRef,
        max_rows: usize,
        max_bytes: u64,
        exec_ctx: &mut vortex::array::ExecutionCtx,
    ) -> [Option<(ChunkWork, u64)>; 2] {
        let raw = chunk.nbytes();
        let decoded = is_decoded_root(&chunk);
        if !decoded && raw > COALESCE_MAX_ENCODED_BYTES {
            // encoded passthrough chunk: never merged, never reordered
            return [
                self.take_pending(),
                Some((ChunkWork::Ready(chunk, None), raw)),
            ];
        }
        let rows = chunk.len();
        // compact-for-residence AFTER the accounting snapshot (value-
        // preserving; the run canonicalizes again at close and the
        // compressor's own entry canonicalizes+compacts, so the emitted leaf
        // bytes cannot depend on the resident representation)
        let chunk = if decoded && raw >= COMPACT_MIN_BYTES {
            compact_for_residence(chunk, exec_ctx)
        } else {
            chunk
        };
        // decoded floor for the byte cap: a tiny ENCODED chunk expands when
        // the run canonicalizes, so never count it below 8 bytes/row
        let bytes = raw.max(rows as u64 * 8);
        // close the run BEFORE it would exceed a cap (a single oversized
        // chunk still goes through alone)
        let flushed = if !self.pending.is_empty()
            && (self.pending_rows + rows > max_rows || self.pending_bytes + bytes > max_bytes)
        {
            self.take_pending()
        } else {
            None
        };
        self.pending_rows += rows;
        self.pending_bytes += bytes;
        if chunk.as_constant().is_none() {
            self.pending_decoded_bytes += chunk.nbytes();
        }
        self.pending.push((chunk, raw, decoded));
        [flushed, None]
    }
}

/// One constant array spanning a whole run of constants of the SAME scalar
/// (`None` unless every part is such a constant). The widen plan
/// synthesizes an all-null constant per chunk for every union column an
/// input lacks — thousands of columns wide on sparse log unions — and
/// concatenating those through canonicalization would materialize 16 B/row
/// views per column for nothing.
fn merge_constant_run(parts: &[(ArrayRef, u64, bool)]) -> Option<ArrayRef> {
    use vortex::array::arrays::ConstantArray;
    let (first, ..) = parts.first()?;
    let scalar = first.as_constant()?;
    let mut len = 0usize;
    for (part, ..) in parts {
        if part.as_constant()? != scalar {
            return None;
        }
        len += part.len();
    }
    Some(ConstantArray::new(scalar.clone(), len).into_array())
}

/// M25: decoded chunks below this size skip compact-for-residence (the copy
/// costs more than it frees).
const COMPACT_MIN_BYTES: u64 = 32 * 1024;

/// Rewrite a decoded-family chunk into owned minimal buffers (canonicalize +
/// compact — the same value-preserving entry the compressor itself applies
/// before scheme selection). Fail-open: on error keep the original chunk
/// (residence optimization only, never correctness).
fn compact_for_residence(chunk: ArrayRef, exec_ctx: &mut vortex::array::ExecutionCtx) -> ArrayRef {
    use vortex::array::CanonicalValidity;
    match chunk
        .clone()
        .execute::<CanonicalValidity>(exec_ctx)
        .and_then(|canonical| canonical.0.compact(exec_ctx))
    {
        Ok(compact) => compact.into_array(),
        Err(error) => {
            log::debug!("vix clustered: compact-for-residence failed (keeping original): {error}");
            chunk
        }
    }
}

/// Online output-size estimator: decoded chunks count at the observed
/// compressed/raw ratio (prior [`RATIO_PRIOR`] until data arrives).
#[derive(Default)]
struct OutputRatio {
    decoded_raw: AtomicU64,
    decoded_out: AtomicU64,
}

impl OutputRatio {
    fn observe(&self, raw: u64, out: u64) {
        self.decoded_raw.fetch_add(raw, Ordering::Relaxed);
        self.decoded_out.fetch_add(out, Ordering::Relaxed);
    }

    fn ratio(&self) -> f64 {
        let raw = self.decoded_raw.load(Ordering::Relaxed);
        if raw == 0 {
            return RATIO_PRIOR;
        }
        let out = self.decoded_out.load(Ordering::Relaxed);
        (out as f64 / raw as f64).max(RATIO_FLOOR)
    }
}

type ChunkTask = vortex::io::runtime::Task<VortexResult<LayoutRef>>;

/// The per-writer leaf submission context: everything a chunk write needs
/// plus the in-flight admission semaphore ([`INFLIGHT_TOTAL_BYTES`]).
struct LeafWriter<'a> {
    handle: &'a Handle,
    session: &'a VortexSession,
    ctx: &'a LayoutWriterContext,
    segment_sink: &'a SegmentSinkRef,
    compressor: &'a Arc<dyn CompressorPlugin>,
    flat: &'a BufferBoundedFlatStrategy,
    ratio: &'a Arc<OutputRatio>,
    field_dtypes: &'a [DType],
    inflight: Arc<Semaphore>,
    inflight_units: u64,
    shared_inflight: &'static Arc<crate::merge_budget::MergeBudget>,
}

impl LeafWriter<'_> {
    /// Admit resident inputs plus estimated canonical storage (awaiting CPU
    /// leaves to return when it is spent; one work is never charged more
    /// than the whole budget, so an oversized chunk still proceeds alone),
    /// then spawn the leaf write in row order behind the column's earlier
    /// tasks.
    async fn submit(
        &self,
        index: usize,
        field_ptr: &mut SequencePointer,
        tasks: &mut Vec<ChunkTask>,
        work: ChunkWork,
        resident: u64,
    ) -> VortexResult<()> {
        let bytes = work.admission_bytes(&self.field_dtypes[index], resident);
        let units = admission_units(bytes, self.inflight_units);
        let permit = Arc::clone(&self.inflight)
            .acquire_many_owned(units)
            .await
            .map_err(|_| vortex_err!("in-flight leaf budget closed"))?;
        // Acquire writer-local before process-wide, consistently for every
        // writer. Neither permit waits on ordered segment emission.
        let permit = (permit, self.shared_inflight.acquire(bytes).await?);
        tasks.push(spawn_chunk_write(
            self.handle,
            self.session,
            self.ctx,
            self.segment_sink,
            self.compressor,
            self.flat,
            self.ratio,
            field_ptr,
            &self.field_dtypes[index],
            work,
            permit,
        ));
        Ok(())
    }
}

/// Concatenate/compress one chunk on the CPU pool, then write it as one
/// flat leaf under the pre-minted stripe-ordered sequence id. `permit` is
/// the work's in-flight admission; it rides into the CPU leaf and drops
/// with the parts only after compressed constant scalars own their storage.
/// Do not hold it across the ordered sink: the producer must be able to submit
/// earlier columns and release their sequence branches to unblock that sink.
#[allow(clippy::too_many_arguments)]
fn spawn_chunk_write(
    handle: &Handle,
    session: &VortexSession,
    ctx: &LayoutWriterContext,
    segment_sink: &SegmentSinkRef,
    compressor: &Arc<dyn CompressorPlugin>,
    flat: &BufferBoundedFlatStrategy,
    ratio: &Arc<OutputRatio>,
    field_ptr: &mut SequencePointer,
    field_dtype: &DType,
    work: ChunkWork,
    permit: (OwnedSemaphorePermit, OwnedSemaphorePermit),
) -> vortex::io::runtime::Task<VortexResult<LayoutRef>> {
    let mut chunk_ptr = field_ptr.advance().descend();
    let sequence_id = chunk_ptr.advance();
    let chunk_eof = chunk_ptr;
    let session = session.clone();
    let ctx = ctx.clone();
    let segment_sink = Arc::clone(segment_sink);
    let compressor = Arc::clone(compressor);
    let flat = flat.clone();
    let ratio = Arc::clone(ratio);
    let field_dtype = field_dtype.clone();
    handle.spawn_nested(move |h| async move {
        let session = session.with_handle(h.clone());
        let cpu_session = session.clone();
        let cpu_dtype = field_dtype.clone();
        let (array, decoded_raw) = h
            .spawn_cpu(move || -> VortexResult<(ArrayRef, u64)> {
                let _permit = permit;
                let mut exec = cpu_session.create_execution_ctx();
                // M25: the ratio-observation raw bytes ride in the work (the
                // AS-PUSHED nbytes) — the resident arrays may be compacted,
                // and the ratio stream must match the un-compacted writer's.
                let (chunk, decoded_raw) = match work {
                    ChunkWork::Sparse(run) => {
                        // positions and values are compressed on their own;
                        // the sparse root is written as built
                        let out = run.into_array(&cpu_dtype, &compressor, &mut exec)?;
                        let out = crate::owned_constants::detach_constant_scalars(out)?;
                        return Ok((out, 0));
                    }
                    ChunkWork::Ready(chunk, raw) => (chunk, raw),
                    ChunkWork::Concat(parts, raw) => {
                        let joined = ChunkedArray::try_new(parts, cpu_dtype)?
                            .into_array()
                            .execute::<Canonical>(&mut exec)?
                            .into_array();
                        (joined, Some(raw))
                    }
                };
                let out = compressor.compress_chunk(&chunk, &mut exec)?;
                let out = crate::owned_constants::detach_constant_scalars(out)?;
                drop(chunk);
                drop(exec);
                Ok((out, decoded_raw.unwrap_or(0)))
            })
            .await?;
        if decoded_raw > 0 {
            ratio.observe(decoded_raw, array.nbytes());
        }
        flat.write_stream(
            ctx,
            segment_sink,
            SequentialStreamAdapter::new(
                field_dtype,
                futures::stream::iter([Ok((sequence_id, array))]),
            )
            .sendable(),
            chunk_eof,
            &session,
        )
        .await
    })
}

#[async_trait]
impl LayoutStrategy for ClusteredDocsStrategy {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        mut stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let dtype = stream.dtype().clone();
        let Some(struct_dtype) = dtype.as_struct_fields_opt() else {
            vortex_bail!("ClusteredDocsStrategy can only write struct-typed streams, got {dtype}");
        };
        if dtype.is_nullable() {
            // the docs writer always produces a non-nullable top struct; a
            // nullable one would need a validity child this layout does not
            // model
            vortex_bail!("ClusteredDocsStrategy requires a non-nullable struct stream");
        }
        let nfields = struct_dtype.nfields();
        let field_dtypes: Vec<DType> = struct_dtype.fields().collect();

        let handle = session.handle();
        let ratio = Arc::new(OutputRatio::default());
        // per column: spawned chunk-layout tasks, in row order
        let mut column_tasks: Vec<Vec<ChunkTask>> = (0..nfields).map(|_| Vec::new()).collect();
        let mut column_rows: Vec<u64> = vec![0; nfields];
        let mut columns: Vec<ColumnState> = (0..nfields).map(|_| ColumnState::default()).collect();
        // per column: the open sparse run, for the types that support one
        let mut sparse: Vec<Option<SparseColumn>> = field_dtypes
            .iter()
            .map(|dtype| SparseColumn::supports(dtype).then(SparseColumn::default))
            .collect();
        let mut sparse_total: u64 = 0;
        let mut total_rows: u64 = 0;
        let inflight_units =
            (self.inflight_total_bytes / INFLIGHT_UNIT).clamp(1, u64::from(u32::MAX));
        let leaf = LeafWriter {
            handle: &handle,
            session,
            ctx: &ctx,
            segment_sink: &segment_sink,
            compressor: &self.compressor,
            flat: &self.flat,
            ratio: &ratio,
            field_dtypes: &field_dtypes,
            inflight: Arc::new(Semaphore::new(inflight_units as usize)),
            inflight_units,
            shared_inflight: crate::merge_budget::shared()?,
        };

        // Open stripe: the first pushed chunk's sequence id is descended
        // into per-column branch pointers (physical order [stripe, column,
        // chunk]); the stripe's later incoming ids are parked so the NEXT
        // stripe stays ordered after this one, and everything drops at
        // stripe close.
        let mut stripe_ptr: Option<SequencePointer> = None;
        let mut field_ptrs: Vec<SequencePointer> = Vec::new();
        let mut parked_ids: Vec<SequenceId> = Vec::new();
        // estimated OUTPUT bytes accumulated in the open stripe
        let mut stripe_encoded: u64 = 0;
        let mut stripe_decoded_raw: u64 = 0;
        // aligned chunks: no column closes by its own caps
        let aligned = self.aligned;
        let (run_max_rows, run_max_bytes) = if aligned {
            (usize::MAX, u64::MAX)
        } else {
            (self.coalesce_max_rows, self.coalesce_max_bytes)
        };
        while let Some(item) = stream.next().await {
            let (sequence_id, chunk) = item?;
            if chunk.is_empty() {
                continue;
            }
            let mut exec = session.create_execution_ctx();
            let struct_chunk = chunk.clone().execute::<StructArray>(&mut exec)?;
            let fields = struct_chunk.fields();
            if fields.len() != nfields {
                vortex_bail!(
                    "docs chunk carries {} fields, schema has {nfields}",
                    fields.len()
                );
            }
            if stripe_ptr.is_none() {
                let mut root = sequence_id.descend();
                field_ptrs = (0..nfields).map(|_| root.advance().descend()).collect();
                stripe_ptr = Some(root);
            } else {
                parked_ids.push(sequence_id);
            }
            total_rows += chunk.len() as u64;
            let mut pending_total: u64 = 0;
            let mut canonicalizer = crate::slice_canonical::SliceCanonicalizer::default();
            let mut prefetch = WindowPrefetch::new(fields.iter(), &sparse);
            prefetch
                .launch(&handle, session, leaf.shared_inflight)
                .await?;
            for (index, field) in fields.iter().enumerate() {
                if let Some(state) = sparse[index].as_mut() {
                    // A deferred slice is counted and filtered as it is: only
                    // its few values are materialized, never the whole window.
                    let source = crate::deferred_canonical::DeferredCanonical::source(field)
                        .unwrap_or(field);
                    let before = state.resident_bytes();
                    let absorbed = state.absorb(source, &mut exec)?;
                    if absorbed {
                        column_rows[index] += field.len() as u64;
                        sparse_total = sparse_total - before + state.resident_bytes();
                        // rows queued on the ordinary path precede this run
                        if let Some((work, resident)) = columns[index].take_pending() {
                            leaf.submit(
                                index,
                                &mut field_ptrs[index],
                                &mut column_tasks[index],
                                work,
                                resident,
                            )
                            .await?;
                        }
                    }
                    // Write the run when it is full, or when this chunk was
                    // refused and has to follow it on the ordinary path.
                    if (!absorbed || state.is_full())
                        && let Some(run) = state.take()
                    {
                        let resident = run.resident_bytes();
                        sparse_total -= resident;
                        leaf.submit(
                            index,
                            &mut field_ptrs[index],
                            &mut column_tasks[index],
                            ChunkWork::Sparse(run),
                            resident,
                        )
                        .await?;
                    }
                    if absorbed {
                        continue;
                    }
                }
                let (field, expansion_permit) = match prefetch.take(index).await {
                    Some(canonical) => {
                        let canonical = canonical?;
                        prefetch
                            .launch(&handle, session, leaf.shared_inflight)
                            .await?;
                        (canonical, None)
                    }
                    None => {
                        resolve_column(field, &mut canonicalizer, &mut exec, leaf.shared_inflight)
                            .await?
                    }
                };
                column_rows[index] += field.len() as u64;
                // M25: root-keyed like the routing below — a decoded root
                // over borrowed encoded buffers is decoded transit, and its
                // output estimate must ride the observed decoded ratio, not
                // count its materialized-views nbytes as if it were output.
                if is_decoded_root(&field) {
                    stripe_decoded_raw += field.nbytes();
                } else {
                    stripe_encoded += field.nbytes();
                }
                let works =
                    columns[index].push(field.clone(), run_max_rows, run_max_bytes, &mut exec);
                // Ownership has moved to the existing bounded pending/leaf
                // path. Release the temporary expanded input before waiting.
                drop(field);
                drop(expansion_permit);
                for (work, resident) in works.into_iter().flatten() {
                    leaf.submit(
                        index,
                        &mut field_ptrs[index],
                        &mut column_tasks[index],
                        work,
                        resident,
                    )
                    .await?;
                }
                pending_total += columns[index].pending_decoded_bytes;
            }
            if sparse_total > SPARSE_TOTAL_BYTES {
                let floor = (SPARSE_TOTAL_BYTES / (4 * nfields.max(1) as u64)).max(1);
                for index in 0..nfields {
                    let Some(state) = sparse[index].as_mut() else {
                        continue;
                    };
                    if state.resident_bytes() < floor {
                        continue;
                    }
                    if let Some(run) = state.take() {
                        let resident = run.resident_bytes();
                        sparse_total -= resident;
                        leaf.submit(
                            index,
                            &mut field_ptrs[index],
                            &mut column_tasks[index],
                            ChunkWork::Sparse(run),
                            resident,
                        )
                        .await?;
                    }
                }
            }
            let estimated = stripe_encoded as f64 + stripe_decoded_raw as f64 * ratio.ratio();
            if estimated >= self.stripe_bytes as f64 {
                // close the stripe: flush open runs into it, then release
                // its sequence branches so the next stripe's (greater) ids
                // can reach the sink
                for index in 0..nfields {
                    if let Some((work, resident)) = columns[index].take_pending() {
                        leaf.submit(
                            index,
                            &mut field_ptrs[index],
                            &mut column_tasks[index],
                            work,
                            resident,
                        )
                        .await?;
                    }
                }
                field_ptrs.clear();
                stripe_ptr = None;
                parked_ids.clear();
                stripe_encoded = 0;
                stripe_decoded_raw = 0;
            } else if aligned {
                // this chunk ends a cell: close the runs that are large
                // enough, so every boundary of every column lies on the
                // grid; constant-only runs and small columns keep growing
                // across cells. Crossing the residency budget closes every
                // run that holds data.
                let over_budget = pending_total > self.coalesce_total_bytes;
                {
                    for index in 0..nfields {
                        let column = &columns[index];
                        if column.pending_decoded_bytes == 0
                            || (!over_budget && column.pending_bytes < ALIGNED_MIN_BYTES)
                        {
                            continue;
                        }
                        if let Some((work, resident)) = columns[index].take_pending() {
                            leaf.submit(
                                index,
                                &mut field_ptrs[index],
                                &mut column_tasks[index],
                                work,
                                resident,
                            )
                            .await?;
                        }
                    }
                }
            } else if pending_total > self.coalesce_total_bytes {
                // writer-wide residency (COALESCE_TOTAL_BYTES): close every
                // run at or above the 1/(4n) floor, mid-stripe, at this one
                // row boundary. Constant parts hold no buffers and merge into
                // one constant at close, so they never count and never trip
                // this.
                let floor = (self.coalesce_total_bytes / (4 * nfields.max(1) as u64)).max(1);
                for index in 0..nfields {
                    if columns[index].pending_decoded_bytes < floor {
                        continue;
                    }
                    if let Some((work, resident)) = columns[index].take_pending() {
                        leaf.submit(
                            index,
                            &mut field_ptrs[index],
                            &mut column_tasks[index],
                            work,
                            resident,
                        )
                        .await?;
                    }
                }
            }
        }
        // final (partial) stripe: `_stripe_root` drops at scope end,
        // releasing the sequence branch
        if let Some(_stripe_root) = stripe_ptr.take() {
            for index in 0..nfields {
                if let Some((work, resident)) = columns[index].take_pending() {
                    leaf.submit(
                        index,
                        &mut field_ptrs[index],
                        &mut column_tasks[index],
                        work,
                        resident,
                    )
                    .await?;
                }
            }
            field_ptrs.clear();
            parked_ids.clear();
        }
        // Runs still open cover each column's rows up to the end of the file.
        // They are written after every stripe, under the end-of-stream
        // pointer, so no stripe waits on a column that is still accumulating.
        // The exhausted stream still owns the pointer its ids came from, which
        // orders before `eof`: release it, or the sink never reaches the tail.
        drop(stream);
        let mut tail = eof;
        for index in 0..nfields {
            let Some(run) = sparse[index].as_mut().and_then(SparseColumn::take) else {
                continue;
            };
            let resident = run.resident_bytes();
            let mut field_ptr = tail.advance().descend();
            leaf.submit(
                index,
                &mut field_ptr,
                &mut column_tasks[index],
                ChunkWork::Sparse(run),
                resident,
            )
            .await?;
        }
        drop(tail);

        // assemble: per column a ChunkedLayout over its chunk layouts (or
        // the single chunk itself), then the StructLayout — the exact tree
        // TableStrategy produced, so readers are unaffected
        let mut children: Vec<LayoutRef> = Vec::with_capacity(nfields);
        for (index, tasks) in column_tasks.into_iter().enumerate() {
            let mut layouts = futures::future::try_join_all(tasks).await?;
            let child = if layouts.len() == 1 {
                layouts.pop().expect("one layout")
            } else {
                ChunkedLayout::new(
                    column_rows[index],
                    field_dtypes[index].clone(),
                    Arc::new(OwnedChildren(layouts)),
                )
                .into_layout()
            };
            children.push(child);
        }
        Ok(StructLayout::new(total_rows, dtype, children).into_layout())
    }
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{ArrayRef as ArrowArrayRef, Int64Array, StringArray},
        datatypes::{DataType as ArrowDataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use vortex::{
        VortexSessionDefault,
        file::OpenOptionsSessionExt,
        io::runtime::{BlockingRuntime, single::SingleThreadRuntime},
    };

    use super::*;
    use crate::container::{BlobHandle, RowSelection, scan_blob};

    #[tokio::test]
    async fn deferred_column_waits_for_budget_before_materializing() {
        use futures::FutureExt;
        use vortex::{
            array::arrays::ConstantArray,
            dtype::Nullability,
            layout::arrays::shared::{Shared, SharedArrayExt},
            scalar::Scalar,
        };
        let session = VortexSession::default();
        let mut exec = session.create_execution_ctx();
        let source = Shared::new(
            ConstantArray::new(Scalar::null(DType::Utf8(Nullability::Nullable)), 8192).into_array(),
        );
        let deferred =
            crate::deferred_canonical::DeferredCanonical::wrap(source.clone().into_array())
                .unwrap();
        let budget = crate::merge_budget::shared().unwrap();
        let held = budget.acquire(u64::MAX).await.unwrap();
        let mut canonicalizer = crate::slice_canonical::SliceCanonicalizer::default();
        let mut resolve = Box::pin(resolve_column(
            &deferred,
            &mut canonicalizer,
            &mut exec,
            budget,
        ));
        assert!(resolve.as_mut().now_or_never().is_none());
        assert!(
            source.current_array_ref().as_constant().is_some(),
            "expanded before admission"
        );
        drop(held);
        let (canonical, permit) = resolve.await.unwrap();
        assert!(canonical.nbytes() >= 8192 * 16);
        // Admission is still owned while the caller accounts for the result.
        let mut exclusive = Box::pin(budget.acquire(u64::MAX));
        assert!(exclusive.as_mut().now_or_never().is_none());
        drop((canonical, permit));
        drop(exclusive.await.unwrap());
    }

    #[test]
    fn deferred_columns_preserve_eager_bytes_and_leaf_boundaries() {
        use vortex::{
            array::{
                arrays::{ConstantArray, PrimitiveArray, VarBinViewArray},
                validity::Validity,
            },
            compressor::BtrBlocksCompressorBuilder,
            dtype::{FieldNames, Nullability},
            encodings::sparse::Sparse,
            file::VortexWriteOptions,
            scalar::Scalar,
        };
        let runtime = SingleThreadRuntime::default();
        use vortex::io::session::RuntimeSessionExt;
        let session = VortexSession::default().with_handle(runtime.handle());
        let mut exec = session.create_execution_ctx();
        let null = Scalar::null(DType::Utf8(Nullability::Nullable));
        let sparse = Sparse::try_new(
            PrimitiveArray::from_iter([17u32, 8193]).into_array(),
            VarBinViewArray::from_iter(
                [Some("rare"), Some("longer than inline")],
                null.dtype().clone(),
            )
            .into_array(),
            16384,
            null.clone(),
            &mut exec,
        )
        .unwrap()
        .into_array();
        let fields = [
            ConstantArray::new(null, 8192).into_array(),
            ConstantArray::new(Scalar::utf8("present", Nullability::Nullable), 8192).into_array(),
            sparse.slice(3..8195).unwrap(),
        ];
        let names = FieldNames::from(["null", "constant", "sparse"]);
        let write = |deferred: bool| {
            let compressor = BtrBlocksCompressorBuilder::from_session(&session)
                .with_compact()
                .build();
            let strategy = ClusteredDocsStrategy::new(
                move |chunk: &ArrayRef, ctx: &mut vortex::array::ExecutionCtx| {
                    compressor.compress(chunk, ctx)
                },
            )
            .with_budgets(64 * 1024, 16384, 512 * 1024)
            .with_resident_budgets(256 * 1024, INFLIGHT_UNIT);
            let mut exec = session.create_execution_ctx();
            let chunks: Vec<_> = (0..5)
                .map(|_| {
                    let fields: Vec<_> = fields
                        .iter()
                        .map(|field| {
                            if deferred {
                                crate::deferred_canonical::DeferredCanonical::wrap(field.clone())
                                    .unwrap()
                            } else {
                                field
                                    .clone()
                                    .execute::<Canonical>(&mut exec)
                                    .unwrap()
                                    .into_array()
                            }
                        })
                        .collect();
                    StructArray::try_new(names.clone(), fields, 8192, Validity::NonNullable)
                        .unwrap()
                        .into_array()
                })
                .collect();
            let mut bytes = Vec::new();
            let mut writer = VortexWriteOptions::new(session.clone())
                .with_strategy(Arc::new(strategy))
                .with_file_statistics(Vec::new())
                .blocking(&runtime)
                .writer(&mut bytes, chunks[0].dtype().clone());
            for chunk in chunks {
                writer.push(chunk).unwrap();
            }
            writer.finish().unwrap();
            bytes
        };
        let eager = write(false);
        let deferred = write(true);
        assert_eq!(column_leaf_extents(&eager), column_leaf_extents(&deferred));
        assert_eq!(eager, deferred, "lazy scan changed the written bytes");
    }

    #[test]
    fn canonical_admission_accounts_for_expansion_and_validity() {
        use vortex::{
            array::arrays::ConstantArray,
            dtype::{Nullability, PType},
            scalar::Scalar,
        };
        let nullable = Nullability::Nullable;
        assert_eq!(
            canonical_row_bytes(&DType::Utf8(nullable), 128 * 1024),
            2 * 1024 * 1024 + 16 * 1024
        );
        assert_eq!(canonical_row_bytes(&DType::Binary(nullable), 9), 146);
        assert_eq!(
            canonical_row_bytes(&DType::Primitive(PType::I64, nullable), 9),
            74
        );
        assert_eq!(canonical_row_bytes(&DType::Bool(nullable), 9), 4);
        assert_eq!(canonical_row_bytes(&DType::Null, 1000), 0);
        assert_eq!(
            canonical_row_bytes(&DType::Utf8(nullable), u64::MAX),
            u64::MAX
        );
        let dtype = DType::Utf8(nullable);
        let part = ConstantArray::new(Scalar::null(dtype.clone()), 64 * 1024).into_array();
        let work = ChunkWork::Concat(vec![part.clone(), part], 0);
        assert_eq!(
            work.admission_bytes(&dtype, 32),
            2 * 1024 * 1024
                + 16 * 1024
                + 32
                + crate::docs_compression::scratch_bytes(&dtype, 128 * 1024, 32)
        );
        assert_eq!(admission_units(0, 8), 1);
        assert_eq!(admission_units(INFLIGHT_UNIT + 1, 8), 2);
        assert_eq!(admission_units(u64::MAX, 8), 8);
    }

    #[tokio::test]
    async fn oversized_admission_waits_and_then_runs_alone() {
        use futures::FutureExt;
        let budget = Arc::new(Semaphore::new(8));
        let first = budget.clone().acquire_owned().await.unwrap();
        let mut oversized = Box::pin(
            budget
                .clone()
                .acquire_many_owned(admission_units(u64::MAX, 8)),
        );
        assert!(oversized.as_mut().now_or_never().is_none());
        drop(first);
        let exclusive = oversized.await.unwrap();
        assert_eq!(budget.available_permits(), 0);
        assert!(budget.clone().try_acquire_owned().is_err());
        drop(exclusive);
        assert_eq!(budget.available_permits(), 8);
    }

    #[test]
    fn admission_budget_does_not_change_output_bytes() {
        let schema = fixture_schema();
        let batches = fixture_batches(8, 1000);
        let write = |inflight| {
            let strategy: Arc<dyn LayoutStrategy> = Arc::new(
                ClusteredDocsStrategy::new(
                    |chunk: &ArrayRef,
                     _ctx: &mut vortex::array::ExecutionCtx|
                     -> VortexResult<ArrayRef> { Ok(chunk.clone()) },
                )
                .with_budgets(u64::MAX, 2000, u64::MAX)
                .with_resident_budgets(COALESCE_TOTAL_BYTES, inflight),
            );
            crate::container::write_vortex_blob(&schema, &batches, strategy, 0).unwrap()
        };
        let normal = write(INFLIGHT_TOTAL_BYTES);
        // Every leaf is oversized at one unit: this also verifies progress
        // without holding permits while the sink waits for sequence order.
        assert_eq!(normal, write(INFLIGHT_UNIT));
        assert_roundtrip(&normal, &batches);
    }

    fn fixture_schema() -> Schema {
        Schema::new(vec![
            Field::new("a", ArrowDataType::Int64, false),
            Field::new("b", ArrowDataType::Utf8, false),
        ])
    }

    /// `nbatches` two-column batches of `rows_per_batch` rows with globally
    /// increasing values.
    fn fixture_batches(nbatches: usize, rows_per_batch: usize) -> Vec<RecordBatch> {
        let schema = Arc::new(fixture_schema());
        (0..nbatches)
            .map(|batch| {
                let base = (batch * rows_per_batch) as i64;
                let a: Vec<i64> = (0..rows_per_batch as i64).map(|i| base + i).collect();
                let b: Vec<String> = a.iter().map(|v| format!("value-{v:08}")).collect();
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(a)) as ArrowArrayRef,
                        Arc::new(StringArray::from(b)) as ArrowArrayRef,
                    ],
                )
                .unwrap()
            })
            .collect()
    }

    /// Per-column `(offset, length)` of every flat leaf, in chunk order,
    /// straight from the blob footer.
    fn column_leaf_extents(blob: &[u8]) -> Vec<(String, Vec<(u64, u64)>)> {
        use vortex::io::session::RuntimeSessionExt;
        let runtime = SingleThreadRuntime::default();
        let session = VortexSession::default().with_handle(runtime.handle());
        let vxf = session
            .open_options()
            .open_buffer(bytes::Bytes::from(blob.to_vec()))
            .unwrap();
        let footer = vxf.footer();
        let segmap = footer.segment_map().clone();
        let root = footer.layout().clone();
        let names: Vec<Arc<str>> = root.child_names().collect();
        let children = root.children().unwrap();
        names
            .iter()
            .zip(children)
            .map(|(name, child)| {
                let mut leaf_segments: Vec<u32> = Vec::new();
                let mut stack = vec![child];
                while let Some(node) = stack.pop() {
                    for segment in node.segment_ids() {
                        leaf_segments.push(*segment);
                    }
                    if let Ok(kids) = node.children() {
                        stack.extend(kids);
                    }
                }
                leaf_segments.sort_unstable();
                let extents = leaf_segments
                    .into_iter()
                    .map(|segment| {
                        let spec = &segmap[segment as usize];
                        (spec.offset, spec.length as u64)
                    })
                    .collect();
                (name.to_string(), extents)
            })
            .collect()
    }

    /// The identity "compressor": every chunk is written as-is, so the test
    /// asserts pure LAYOUT behavior (order/segmentation), not encodings.
    fn identity_strategy(
        stripe_bytes: u64,
        max_rows: usize,
        max_bytes: u64,
    ) -> Arc<dyn LayoutStrategy> {
        Arc::new(
            ClusteredDocsStrategy::new(
                |chunk: &ArrayRef,
                 _ctx: &mut vortex::array::ExecutionCtx|
                 -> VortexResult<ArrayRef> { Ok(chunk.clone()) },
            )
            .with_budgets(stripe_bytes, max_rows, max_bytes),
        )
    }

    /// Stripe clustering: with a stripe budget that splits the input, each
    /// column's leaves are physically CONTIGUOUS within a stripe and the
    /// columns' runs are ordered (col0 run, then col1 run) — the property
    /// that keeps a projected ranged read from fetching unprojected bytes.
    #[test]
    fn stripes_cluster_columns_physically() {
        // 8 batches x 1k rows; tiny coalesce caps keep one leaf per batch,
        // and a small stripe budget forces >=2 stripes
        let batches = fixture_batches(8, 1000);
        let blob = crate::container::write_vortex_blob(
            &fixture_schema(),
            &batches,
            identity_strategy(64 * 1024, 1000, 1),
            0,
        )
        .unwrap();

        let columns = column_leaf_extents(&blob);
        assert_eq!(columns.len(), 2);
        let (a_name, a_extents) = &columns[0];
        let (b_name, b_extents) = &columns[1];
        assert_eq!(a_name, "a");
        assert_eq!(b_name, "b");
        assert_eq!(a_extents.len(), 8, "one leaf per pushed batch");
        assert_eq!(b_extents.len(), 8);

        // reconstruct stripes: a stripe starts wherever column a's leaf is
        // NOT adjacent to its previous leaf (alignment padding tolerated)
        let adjacent = |prev: (u64, u64), next: (u64, u64)| {
            next.0 >= prev.0 + prev.1 && next.0 - (prev.0 + prev.1) <= 64
        };
        let mut stripe_starts = vec![0usize];
        for i in 1..a_extents.len() {
            if !adjacent(a_extents[i - 1], a_extents[i]) {
                stripe_starts.push(i);
            }
        }
        assert!(
            stripe_starts.len() >= 2,
            "the 64KiB stripe budget must split 8x1k rows into >=2 stripes, got {stripe_starts:?}"
        );
        // per stripe: a's run is contiguous, b's run is contiguous, and the
        // whole a-run precedes the whole b-run
        let mut bounds = stripe_starts.clone();
        bounds.push(a_extents.len());
        for window in bounds.windows(2) {
            let (start, end) = (window[0], window[1]);
            for i in start + 1..end {
                assert!(
                    adjacent(a_extents[i - 1], a_extents[i]),
                    "column a leaves must be contiguous within a stripe: {:?} -> {:?}",
                    a_extents[i - 1],
                    a_extents[i]
                );
                assert!(
                    adjacent(b_extents[i - 1], b_extents[i]),
                    "column b leaves must be contiguous within a stripe: {:?} -> {:?}",
                    b_extents[i - 1],
                    b_extents[i]
                );
            }
            let a_end = a_extents[end - 1].0 + a_extents[end - 1].1;
            assert!(
                b_extents[start].0 >= a_end,
                "column b's stripe run must start after column a's ends: b at {} vs a end {a_end}",
                b_extents[start].0
            );
        }

        // and the bytes round-trip
        assert_roundtrip(&blob, &batches);
    }

    /// Decoded-run coalescing: consecutive decoded chunks concatenate up to
    /// the row cap, shrinking per-column chunk counts while the rows
    /// round-trip exactly.
    #[test]
    fn decoded_runs_coalesce_to_row_cap() {
        // 16 batches x 500 rows, cap 2000 rows -> 4 leaves per column
        let batches = fixture_batches(16, 500);
        let blob = crate::container::write_vortex_blob(
            &fixture_schema(),
            &batches,
            identity_strategy(u64::MAX, 2000, u64::MAX),
            0,
        )
        .unwrap();
        let columns = column_leaf_extents(&blob);
        for (name, extents) in &columns {
            assert_eq!(
                extents.len(),
                4,
                "column {name}: 16x500 rows under a 2000-row cap must make 4 leaves"
            );
        }
        assert_roundtrip(&blob, &batches);
    }

    /// Writer-wide residency: when the open runs' resident sum crosses the
    /// total budget, the heavy column closes early (finer leaves) while the
    /// narrow column, under the floor, keeps coalescing to its row cap. A one-unit
    /// in-flight budget serializes every leaf admission behind the previous
    /// CPU leaf — the starved path must complete (no deadlock on the
    /// single-thread driver) and the rows must round-trip.
    #[test]
    fn total_budget_closes_heaviest_runs_first() {
        // 16 batches x 500 rows: `a` is 4,000 B/chunk (at most 16,000 B
        // pending under its 2000-row cap), `b` (64-char strings) 40,000
        // B/chunk; a 128 KiB budget trips on `b` alone and its 16 KiB floor
        // (budget / 4n) exempts `a` at every trip
        let schema = Arc::new(fixture_schema());
        let batches: Vec<RecordBatch> = (0..16)
            .map(|batch| {
                let base = (batch * 500) as i64;
                let a: Vec<i64> = (0..500).map(|i| base + i).collect();
                let b: Vec<String> = a.iter().map(|v| format!("{v:064}")).collect();
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(a)) as ArrowArrayRef,
                        Arc::new(StringArray::from(b)) as ArrowArrayRef,
                    ],
                )
                .unwrap()
            })
            .collect();
        let strategy: Arc<dyn LayoutStrategy> = Arc::new(
            ClusteredDocsStrategy::new(
                |chunk: &ArrayRef,
                 _ctx: &mut vortex::array::ExecutionCtx|
                 -> VortexResult<ArrayRef> { Ok(chunk.clone()) },
            )
            .with_budgets(u64::MAX, 2000, u64::MAX)
            .with_resident_budgets(128 * 1024, INFLIGHT_UNIT),
        );
        let blob = crate::container::write_vortex_blob(&schema, &batches, strategy, 0).unwrap();
        let columns = column_leaf_extents(&blob);
        let (_, a_extents) = &columns[0];
        let (_, b_extents) = &columns[1];
        assert_eq!(
            a_extents.len(),
            4,
            "the narrow column stays below the floor and keeps its row-cap leaves"
        );
        assert!(
            b_extents.len() > 4,
            "the heavy column must close before its row cap once the writer-wide budget \
             trips, got {} leaves",
            b_extents.len()
        );
        assert_roundtrip(&blob, &batches);
    }

    /// Read the blob back and compare against the pushed batches, row by
    /// row (concatenated; scanned columns are cast to the fixture types —
    /// vortex canonical strings decode as Utf8View).
    fn assert_roundtrip(blob: &[u8], batches: &[RecordBatch]) {
        let got = scan_blob(
            &BlobHandle::Mem(bytes::Bytes::from(blob.to_vec())),
            None,
            RowSelection::All,
        )
        .unwrap();
        let schema = Arc::new(fixture_schema());
        let got: Vec<RecordBatch> = got
            .iter()
            .map(|batch| {
                let columns: Vec<ArrowArrayRef> = batch
                    .columns()
                    .iter()
                    .zip(schema.fields())
                    .map(|(column, field)| arrow::compute::cast(column, field.data_type()).unwrap())
                    .collect();
                RecordBatch::try_new(Arc::clone(&schema), columns).unwrap()
            })
            .collect();
        let want = arrow::compute::concat_batches(&schema, batches).unwrap();
        let got = arrow::compute::concat_batches(&schema, &got).unwrap();
        assert_eq!(got.num_rows(), want.num_rows());
        assert_eq!(got, want, "clustered write must round-trip the rows");
    }

    fn sparse_schema() -> Schema {
        Schema::new(vec![
            Field::new("a", ArrowDataType::Int64, false),
            Field::new("rare", ArrowDataType::Utf8, true),
            Field::new("empty", ArrowDataType::Utf8, true),
            Field::new("burst", ArrowDataType::Utf8, true),
        ])
    }

    /// 8 batches x 2k rows: `rare` has three values in all, `empty` none,
    /// `burst` is fully set in batch 2 only.
    fn sparse_batches() -> Vec<RecordBatch> {
        let schema = Arc::new(sparse_schema());
        (0..8usize)
            .map(|batch| {
                let rows = 2000usize;
                let a =
                    Int64Array::from_iter_values((0..rows).map(|row| (batch * rows + row) as i64));
                let rare = StringArray::from_iter((0..rows).map(|row| match (batch, row) {
                    (3, 17) => Some("first".to_string()),
                    (3, 1999) => Some(String::new()),
                    (6, 0) => Some("x".repeat(300)),
                    _ => None,
                }));
                let empty = StringArray::from_iter((0..rows).map(|_| None::<&str>));
                let burst = StringArray::from_iter(
                    (0..rows).map(|row| (batch == 2).then(|| format!("burst-{row}"))),
                );
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(a) as ArrowArrayRef,
                        Arc::new(rare),
                        Arc::new(empty),
                        Arc::new(burst),
                    ],
                )
                .unwrap()
            })
            .collect()
    }

    fn assert_sparse_roundtrip(blob: &[u8], batches: &[RecordBatch]) {
        let schema = Arc::new(sparse_schema());
        let got = scan_blob(
            &BlobHandle::Mem(bytes::Bytes::from(blob.to_vec())),
            None,
            RowSelection::All,
        )
        .unwrap();
        let got: Vec<RecordBatch> = got
            .iter()
            .map(|batch| {
                let columns: Vec<ArrowArrayRef> = batch
                    .columns()
                    .iter()
                    .zip(schema.fields())
                    .map(|(column, field)| arrow::compute::cast(column, field.data_type()).unwrap())
                    .collect();
                RecordBatch::try_new(Arc::clone(&schema), columns).unwrap()
            })
            .collect();
        let want = arrow::compute::concat_batches(&schema, batches).unwrap();
        let got = arrow::compute::concat_batches(&schema, &got).unwrap();
        assert_eq!(got, want, "sparse runs must round-trip every row");
    }

    #[test]
    fn nearly_empty_columns_are_one_leaf_written_after_the_stripes() {
        let batches = sparse_batches();
        // tiny caps: one leaf per batch on the ordinary path, several stripes
        let blob = crate::container::write_vortex_blob(
            &sparse_schema(),
            &batches,
            identity_strategy(8 * 1024, 2000, 1),
            0,
        )
        .unwrap();
        let columns = column_leaf_extents(&blob);
        let extents = |name: &str| {
            columns
                .iter()
                .find(|(column, _)| column == name)
                .map(|(_, extents)| extents.clone())
                .unwrap()
        };
        let dense_end = extents("a")
            .iter()
            .map(|(offset, len)| offset + len)
            .max()
            .unwrap();
        assert_eq!(
            extents("a").len(),
            8,
            "the dense column keeps one leaf per batch"
        );
        for name in ["rare", "empty"] {
            let leaves = extents(name);
            assert!(!leaves.is_empty());
            // one array may serialize into several segments; all of them sit
            // after the last dense leaf, i.e. behind every stripe
            assert!(
                leaves.iter().all(|(offset, _)| *offset >= dense_end),
                "{name} must be written after the stripes: {leaves:?} vs {dense_end}"
            );
            assert!(
                leaves.len() < 8,
                "{name} must not keep one leaf per batch: {leaves:?}"
            );
        }
        assert_sparse_roundtrip(&blob, &batches);
    }

    #[test]
    fn a_dense_chunk_ends_the_run_and_rows_stay_in_order() {
        let batches = sparse_batches();
        let blob = crate::container::write_vortex_blob(
            &sparse_schema(),
            &batches,
            identity_strategy(8 * 1024, 2000, 1),
            0,
        )
        .unwrap();
        // `burst`: batches 0-1 form a run, batch 2 is dense, and the column is
        // then dense over the rows seen, so batches 3-7 take the ordinary path
        let columns = column_leaf_extents(&blob);
        let burst = &columns.iter().find(|(name, _)| name == "burst").unwrap().1;
        assert!(
            burst.len() >= 3,
            "run + dense batch + later batches: {burst:?}"
        );
        assert_sparse_roundtrip(&blob, &batches);
        // the same rows through the default budgets (one stripe, coarse runs)
        let blob = crate::container::write_vortex_blob(
            &sparse_schema(),
            &batches,
            Arc::new(ClusteredDocsStrategy::new(
                |chunk: &ArrayRef,
                 _ctx: &mut vortex::array::ExecutionCtx|
                 -> VortexResult<ArrayRef> { Ok(chunk.clone()) },
            )),
            0,
        )
        .unwrap();
        assert_sparse_roundtrip(&blob, &batches);
    }
}
