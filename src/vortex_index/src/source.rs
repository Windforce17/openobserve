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

//! Ranged access to a `.vix` container.
//!
//! [`VixRangeSource`] abstracts "fetch these bytes of one immutable object"
//! so the readers ([`crate::VixReader::open_ranged`],
//! [`crate::VixDocs::open_ranged`]) can evaluate queries over an object-store
//! file without downloading it: the puffin footer comes from a tail fetch,
//! the dictionary from one small fetch, and the `terms`/`docs` blobs are
//! opened lazily as Vortex files whose segment reads translate to
//! chunk-granular range fetches (coalesced by vortex's IO layer).
//!
//! [`BlobReadAt`] is the bridge into vortex: it implements
//! [`vortex::io::VortexReadAt`] over a byte *window* of the source (one
//! puffin blob), adding the blob's base offset to every read. We bridge at
//! the `VortexReadAt` level (not `SegmentSource`) so vortex keeps its own
//! request coalescing, alignment handling and footer machinery.

use std::{
    cell::{Cell, RefCell},
    fmt,
    ops::Range,
    sync::{Arc, OnceLock, Weak},
};

use bytes::{Bytes, BytesMut};
use futures::{FutureExt, future::BoxFuture};
use vortex::{
    array::buffer::BufferHandle,
    buffer::{Alignment, ByteBuffer},
    error::{VortexResult, vortex_err},
    file::{DeserializeStep, Footer},
    io::{CoalesceConfig, VortexReadAt},
    session::VortexSession,
};

use crate::error::{Result, VixError};

/// Cancellation state belonging to one operation, never to a cached reader.
pub trait VixReadOperation: Send + Sync {
    fn is_cancelled(&self) -> bool;

    /// Admit absolute reader-owned bytes (retained plus pending allocations).
    /// This is independent of physical IO admission and defaults to unrestricted.
    fn check_memory(&self, _owned_bytes: usize) -> Result<()> {
        Ok(())
    }

    /// Try absolute reader ownership (retained plus all pending allocations),
    /// not a delta. Ok(false) declines optional growth without poisoning required
    /// reads; Err preserves cancellation or an existing failure and must propagate.
    /// Unknown owners conservatively decline; successful owners retain the lease.
    fn try_check_memory(&self, _owned_bytes: usize) -> Result<bool> {
        Ok(false)
    }

    /// Own a newly allocated IO payload until its last buffer reference drops.
    /// Shared resident bytes and opening metadata do not use this hook.
    fn reserve_io(&self, _bytes: usize) -> Result<Option<Arc<dyn Send + Sync>>> {
        Ok(None)
    }

    /// Execution policy is private to this operation, never to a cached reader.
    fn scan_options(&self) -> crate::NativeScanOptions {
        crate::NativeScanOptions::default()
    }

    /// Admit decoded merge batches before they enter the producer channel.
    /// Returned buffers must retain their admission through downstream slices.
    fn own_merge_batch(
        &self,
        batch: arrow::record_batch::RecordBatch,
        _region: Arc<dyn Send + Sync>,
    ) -> Result<arrow::record_batch::RecordBatch> {
        Ok(batch)
    }

    /// Only callers with strong allocation ownership may queue conversions.
    fn supports_conversion(&self) -> bool {
        false
    }

    /// Reserve an additional, independently owned allocation before creating it.
    /// The returned owner must remain alive until that allocation is released.
    fn reserve_conversion(&self, _bytes: usize) -> Result<Box<dyn Send + Sync>> {
        Err(VixError::Malformed(
            "operation does not own conversion memory".to_string(),
        ))
    }

    /// Transfer an admitted conversion's Arrow buffers to downstream owners
    /// before its native envelope releases credits. Never called for unknown
    /// inline backing trees.
    fn own_conversion_output(
        &self,
        _batch: arrow::record_batch::RecordBatch,
        _owner: Arc<dyn Send + Sync>,
    ) -> Result<arrow::record_batch::RecordBatch> {
        Err(VixError::Malformed(
            "operation does not own downstream conversion buffers".to_string(),
        ))
    }

    /// Acquire a process-wide CPU-bound decode/intersect permit, polling
    /// cancellation while waiting. Returns `Ok(None)` when the caller installs
    /// no decode gate.
    ///
    /// Callers must never perform blocking IO while holding the returned permit.
    fn acquire_decode_permit(&self) -> Result<Option<Box<dyn Send + Sync>>> {
        Ok(None)
    }
}

struct OwnedIoBytes<T> {
    bytes: T,
    _charge: Arc<dyn Send + Sync>,
}

impl<T: AsRef<[u8]>> AsRef<[u8]> for OwnedIoBytes<T> {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

fn own_io_bytes(bytes: Bytes, operation: Option<&dyn VixReadOperation>) -> Result<Bytes> {
    match operation
        .map(|op| op.reserve_io(bytes.len()))
        .transpose()?
        .flatten()
    {
        Some(charge) => Ok(Bytes::from_owner(OwnedIoBytes {
            bytes,
            _charge: charge,
        })),
        None => Ok(bytes),
    }
}

thread_local! {
    static READ_OPERATION: RefCell<Option<Arc<dyn VixReadOperation>>> = const { RefCell::new(None) };
    /// Scan-local override of the vortex coalescing gap (`None` = the
    /// object-store default of 1 MiB).
    static COALESCE_DISTANCE: Cell<Option<u64>> = const { Cell::new(None) };
    static READER_MEMORY: RefCell<Option<Arc<crate::reader::ReaderMemory>>> = const { RefCell::new(None) };
    /// Windows prefetched for ONE ranged blob (identified by its footer
    /// state) by the operation running on this thread.
    static PREFETCHED: RefCell<Option<(usize, Arc<PrefetchedWindows>)>> = const { RefCell::new(None) };
    /// True while the current thread holds a CPU-bound decode permit via
    /// [`acquire_decode_permit`]. Guards against reentrant self-deadlock and
    /// catches accidental blocking IO inside a decode section.
    static HOLDING_DECODE_PERMIT: Cell<bool> = const { Cell::new(false) };
}

/// Byte windows of one blob's object fetched ahead of the scans that need
/// them (the field-scoped prefetch bundle): absolute source offsets, kept
/// sorted and non-overlapping. The IO bridge serves any read lying fully
/// inside a window without touching the source. Operation-scoped — registered
/// for one blob through [`RangedBlob::prefetch_scope`], never reader state.
pub(crate) struct PrefetchedWindows {
    windows: parking_lot::RwLock<Vec<(Range<u64>, Bytes)>>,
    /// A recording set also ABSORBS every range the bridge fetches while it
    /// is registered, so later scans on the same handle re-read nothing
    /// (the detached docs handle of a residual filter: one conjunct's
    /// column fetch serves the next conjunct's). Bounded by the caller's
    /// read plan; never reader state.
    records: bool,
    memo: Option<BoundedReadMemo>,
}

/// Compact copies avoid retaining an arbitrarily large source allocation through
/// a small Bytes slice. Reservations follow the copies through cache-hit slices.
struct BoundedReadMemo {
    state: parking_lot::Mutex<ReadMemoState>,
    memory: Arc<crate::reader::ReaderMemory>,
    max_bytes: usize,
    max_entries: usize,
    _metadata: crate::reader::PendingMemory,
}

struct ReadMemoState {
    windows: Vec<(Range<u64>, Bytes)>,
    bytes: usize,
    entries: usize,
}

impl BoundedReadMemo {
    // Bytes' shared allocation and the PendingMemory owner are separately owned
    // from the range vector. Include both headers in each payload reservation.
    const PAYLOAD_OVERHEAD: usize = std::mem::size_of::<Bytes>()
        + std::mem::size_of::<crate::reader::PendingMemory>()
        + 8 * std::mem::size_of::<usize>();

    fn new(
        memory: Arc<crate::reader::ReaderMemory>,
        max_bytes: usize,
        max_entries: usize,
    ) -> Result<Option<Self>> {
        let Some(metadata) = max_entries
            .checked_mul(std::mem::size_of::<(Range<u64>, Bytes)>())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<PrefetchedWindows>()))
            .and_then(|bytes| bytes.checked_add(2 * std::mem::size_of::<usize>()))
        else {
            return Ok(None);
        };
        if metadata > max_bytes {
            return Ok(None);
        }
        let Some(pending) = Self::reserve(&memory, metadata, current_read_operation().as_deref())?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            state: parking_lot::Mutex::new(ReadMemoState {
                windows: Vec::with_capacity(max_entries),
                bytes: metadata,
                entries: 0,
            }),
            memory,
            max_bytes,
            max_entries,
            _metadata: pending,
        }))
    }

    fn reserve(
        memory: &Arc<crate::reader::ReaderMemory>,
        bytes: usize,
        operation: Option<&dyn VixReadOperation>,
    ) -> Result<Option<crate::reader::PendingMemory>> {
        memory.try_reserve_with(bytes, |owned| try_check_operation_memory(operation, owned))
    }

    fn covering(&self, range: &Range<u64>) -> Option<Bytes> {
        self.state
            .lock()
            .windows
            .iter()
            .find(|(window, _)| window.start <= range.start && range.end <= window.end)
            .map(|(window, bytes)| {
                bytes.slice(
                    (range.start - window.start) as usize..(range.end - window.start) as usize,
                )
            })
    }

    fn record(
        &self,
        range: Range<u64>,
        bytes: &Bytes,
        operation: Option<&dyn VixReadOperation>,
    ) -> Result<()> {
        if range.is_empty() {
            return Ok(());
        }
        let Some(charge) = bytes.len().checked_add(Self::PAYLOAD_OVERHEAD) else {
            return Ok(());
        };
        {
            let mut state = self.state.lock();
            if state.entries >= self.max_entries
                || charge > self.max_bytes.saturating_sub(state.bytes)
                || state
                    .windows
                    .iter()
                    .any(|(window, _)| window.start <= range.start && range.end <= window.end)
            {
                return Ok(());
            }
            state.entries += 1;
            state.bytes += charge;
        }
        // Roll back the in-flight bounds as well as ReaderMemory on refusal,
        // cancellation, callback error or panic, without holding a lock at admission.
        struct Entry<'a> {
            memo: &'a BoundedReadMemo,
            charge: usize,
            committed: bool,
        }
        impl Drop for Entry<'_> {
            fn drop(&mut self) {
                if !self.committed {
                    let mut state = self.memo.state.lock();
                    state.entries -= 1;
                    state.bytes -= self.charge;
                }
            }
        }
        let mut entry = Entry {
            memo: self,
            charge,
            committed: false,
        };
        if let Some(pending) = Self::reserve(&self.memory, charge, operation)? {
            let copy = pending.own(Bytes::copy_from_slice(bytes));
            self.state.lock().windows.push((range, copy));
            entry.committed = true;
        }
        Ok(())
    }
}

impl PrefetchedWindows {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            windows: parking_lot::RwLock::new(Vec::new()),
            records: false,
            memo: None,
        })
    }

    /// A set that records what is fetched under it (see `records`).
    pub(crate) fn recording() -> Arc<Self> {
        Arc::new(Self {
            windows: parking_lot::RwLock::new(Vec::new()),
            records: true,
            memo: None,
        })
    }

    pub(crate) fn bounded_recording(
        memory: Arc<crate::reader::ReaderMemory>,
        max_bytes: usize,
        max_entries: usize,
    ) -> Result<Option<Arc<Self>>> {
        let Some(memo) = BoundedReadMemo::new(memory, max_bytes, max_entries)? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            windows: parking_lot::RwLock::new(Vec::new()),
            records: true,
            memo: Some(memo),
        })))
    }

    pub(crate) fn records(&self) -> bool {
        self.records
    }

    /// Register `bytes` as the content of `range`, merging with adjacent or
    /// overlapping windows so a coalesced read over neighbours stays covered.
    pub(crate) fn add(&self, range: Range<u64>, bytes: Bytes) -> Result<()> {
        // The field prefetch caller already reserves these windows through
        // ReaderMemory. Only recording IO windows need payload ownership.
        self.add_with_operation(range, bytes, None)
    }

    fn add_with_operation(
        &self,
        range: Range<u64>,
        bytes: Bytes,
        operation: Option<&dyn VixReadOperation>,
    ) -> Result<()> {
        debug_assert_eq!(bytes.len() as u64, range.end - range.start);
        if let Some(memo) = &self.memo {
            return memo.record(range, &bytes, operation);
        }
        if range.is_empty() {
            return Ok(());
        }
        let mut windows = self.windows.write();
        let first = windows.partition_point(|(window, _)| window.end < range.start);
        let last = windows.partition_point(|(window, _)| window.start <= range.end);
        if first == last {
            windows.insert(first, (range, bytes));
            return Ok(());
        }
        // Every drained neighbour touches `range`, and neighbours are pairwise
        // disjoint, so in start order each part begins at or before the bytes
        // stitched so far — the union is one gap-free window.
        let mut parts: Vec<(Range<u64>, Bytes)> = windows.drain(first..last).collect();
        parts.push((range, bytes));
        parts.sort_by_key(|(window, _)| window.start);
        let start = parts[0].0.start;
        let end = parts
            .iter()
            .map(|(window, _)| window.end)
            .max()
            .expect("at least the new window");
        let mut merged = BytesMut::with_capacity((end - start) as usize);
        let mut offset = start;
        for (window, data) in parts {
            if window.end <= offset {
                continue;
            }
            debug_assert!(window.start <= offset, "prefetch windows must touch");
            merged.extend_from_slice(&data[(offset - window.start) as usize..]);
            offset = window.end;
        }
        debug_assert_eq!(offset, end);
        windows.insert(
            first,
            (start..end, own_io_bytes(merged.freeze(), operation)?),
        );
        Ok(())
    }

    /// The bytes of `range` when a single window covers all of it.
    pub(crate) fn covering(&self, range: &Range<u64>) -> Option<Bytes> {
        if let Some(memo) = &self.memo {
            return memo.covering(range);
        }
        let windows = self.windows.read();
        let index = windows
            .partition_point(|(window, _)| window.start <= range.start)
            .checked_sub(1)?;
        let (window, bytes) = &windows[index];
        (range.end <= window.end).then(|| {
            bytes.slice((range.start - window.start) as usize..(range.end - window.start) as usize)
        })
    }

    pub(crate) fn covers(&self, range: &Range<u64>) -> bool {
        range.is_empty() || self.covering(range).is_some()
    }
}

/// Restores the previously registered prefetch when dropped.
pub(crate) struct PrefetchScope(Option<(usize, Arc<PrefetchedWindows>)>);

impl Drop for PrefetchScope {
    fn drop(&mut self) {
        let inner = PREFETCHED.with(|slot| slot.replace(self.0.take()));
        drop(inner);
    }
}

/// Run synchronous work with operation-local cancellation, restoring the
/// previous scope on normal return, nested calls, and unwinding.
pub fn with_read_operation<T>(operation: Arc<dyn VixReadOperation>, work: impl FnOnce() -> T) -> T {
    with_operation_binding(operation, || {
        let _native_scope = crate::container::enter_native_read_scope();
        work()
    })
}

/// Residual verification is part of the enclosing logical operation. Preserve its
/// registry and one-shot footer, but bind every newly opened IO bridge to the
/// residual owner. Without an enclosing operation, own and clear a fresh scope.
pub(crate) fn with_residual_read_operation<T>(
    operation: Arc<crate::reader::ResidualReadOperation>,
    work: impl FnOnce() -> T,
) -> T {
    if current_read_operation().is_some() {
        with_operation_binding(operation, work)
    } else {
        with_read_operation(operation, work)
    }
}

fn with_operation_binding<T>(operation: Arc<dyn VixReadOperation>, work: impl FnOnce() -> T) -> T {
    struct Restore(Option<Arc<dyn VixReadOperation>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let inner = READ_OPERATION.with(|slot| slot.replace(self.0.take()));
            drop(inner);
        }
    }
    let _restore = Restore(READ_OPERATION.with(|slot| slot.replace(Some(operation))));
    work()
}

/// Count metadata is physically interleaved with large postings segments.
/// Coalesce adjacent count reads, but never pay for an unrequested gap.
/// The setting is captured by the ephemeral IO bridge, not cached footers.
pub(crate) fn with_exact_range_reads<T>(work: impl FnOnce() -> T) -> T {
    with_coalesce_distance(0, work)
}

/// Run `work` with vortex segment coalescing limited to gaps of at most
/// `distance` bytes: point reads of a few cells spread over a blob merge
/// each chunk's adjacent column segments into one request without
/// fetching the untouched chunks between them.
pub(crate) fn with_coalesce_distance<T>(distance: u64, work: impl FnOnce() -> T) -> T {
    struct Restore(Option<u64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            COALESCE_DISTANCE.with(|slot| slot.set(self.0));
        }
    }
    let _restore = Restore(COALESCE_DISTANCE.with(|slot| slot.replace(Some(distance))));
    work()
}

pub(crate) fn current_read_operation() -> Option<Arc<dyn VixReadOperation>> {
    READ_OPERATION.with(|slot| slot.borrow().clone())
}

/// Check the current synchronous operation without modifying shared state.
pub fn check_read_cancelled() -> std::result::Result<(), VixError> {
    if current_read_operation().is_some_and(|op| op.is_cancelled()) {
        Err(VixError::Cancelled)
    } else {
        Ok(())
    }
}

/// Admit current/pending reader ownership before allocating. Preserve the
/// operation's typed error chain, with cancellation taking precedence.
pub fn check_read_memory(owned_bytes: usize) -> Result<()> {
    check_operation_memory(current_read_operation().as_deref(), owned_bytes)
}

pub(crate) fn try_check_read_memory(owned_bytes: usize) -> Result<bool> {
    try_check_operation_memory(current_read_operation().as_deref(), owned_bytes)
}

fn try_check_operation_memory(
    operation: Option<&dyn VixReadOperation>,
    owned_bytes: usize,
) -> Result<bool> {
    let Some(operation) = operation else {
        return Ok(true);
    };
    if operation.is_cancelled() {
        return Err(VixError::Cancelled);
    }
    let result = operation.try_check_memory(owned_bytes);
    if operation.is_cancelled() {
        return Err(VixError::Cancelled);
    }
    result
}

pub(crate) fn check_operation_memory(
    operation: Option<&dyn VixReadOperation>,
    owned_bytes: usize,
) -> Result<()> {
    if let Some(operation) = operation {
        if operation.is_cancelled() {
            return Err(VixError::Cancelled);
        }
        let result = operation.check_memory(owned_bytes);
        if operation.is_cancelled() {
            return Err(VixError::Cancelled);
        }
        result?;
    }
    Ok(())
}

pub(crate) struct ReaderMemoryScope(Option<Arc<crate::reader::ReaderMemory>>);

impl Drop for ReaderMemoryScope {
    fn drop(&mut self) {
        READER_MEMORY.with(|slot| *slot.borrow_mut() = self.0.take());
    }
}

pub(crate) fn enter_reader_memory(memory: Arc<crate::reader::ReaderMemory>) -> ReaderMemoryScope {
    ReaderMemoryScope(READER_MEMORY.with(|slot| slot.replace(Some(memory))))
}

pub(crate) fn current_reader_memory_if_present() -> Option<Arc<crate::reader::ReaderMemory>> {
    READER_MEMORY.with(|slot| slot.borrow().clone())
}

pub(crate) fn current_reader_memory() -> Arc<crate::reader::ReaderMemory> {
    current_reader_memory_if_present()
        .unwrap_or_else(|| Arc::new(crate::reader::ReaderMemory::new()))
}

/// RAII guard for a CPU-bound posting decode/intersect permit.
pub(crate) struct DecodePermitGuard {
    _permit: Option<Box<dyn Send + Sync>>,
    entered: bool,
}

impl Drop for DecodePermitGuard {
    fn drop(&mut self) {
        if self.entered {
            HOLDING_DECODE_PERMIT.with(|slot| slot.set(false));
        }
    }
}

/// Acquire the current operation's CPU-bound decode/intersect permit (if any).
/// Reentrant acquisition on the same thread is a no-op to prevent self-deadlock.
pub(crate) fn acquire_decode_permit() -> Result<DecodePermitGuard> {
    if HOLDING_DECODE_PERMIT.with(Cell::get) {
        return Ok(DecodePermitGuard {
            _permit: None,
            entered: false,
        });
    }
    let permit = match current_read_operation() {
        Some(op) => op.acquire_decode_permit()?,
        None => None,
    };
    HOLDING_DECODE_PERMIT.with(|slot| slot.set(true));
    Ok(DecodePermitGuard {
        _permit: permit,
        entered: true,
    })
}

#[inline]
fn holding_decode_permit() -> bool {
    HOLDING_DECODE_PERMIT.with(Cell::get)
}

fn fetch_error(error: anyhow::Error) -> VixError {
    if check_read_cancelled().is_err()
        || matches!(error.downcast_ref::<VixError>(), Some(VixError::Cancelled))
    {
        VixError::Cancelled
    } else {
        // Keep the original typed IO error/cause rather than relabeling it as
        // corrupt immutable file contents.
        VixError::Callback(error)
    }
}

/// Detach a long-lived slice from any larger parent allocation. Unique IO
/// buffers transfer ownership without copying; shared slices copy only their
/// visible window. Shrinking removes unused capacity from retained owners.
pub(crate) fn compact_bytes(bytes: Bytes) -> Bytes {
    let mut bytes = Vec::<u8>::from(bytes);
    bytes.shrink_to_fit();
    Bytes::from(bytes)
}

/// A random-access byte source over one immutable `.vix` object.
///
/// Contract:
/// - `len()` is the exact object size in bytes; `fetch(range)` must return exactly `range.end -
///   range.start` bytes for any `range` within `0..len()`.
/// - The returned future must be **executor-agnostic**: it is polled on vortex's single-thread
///   executor (no tokio reactor). Implementations doing real IO should run the IO on their own
///   runtime and hand the result over a channel; in-memory implementations can return ready
///   futures.
/// The trivial in-memory [`VixRangeSource`]: ranges slice a resident
/// `Bytes`. Tests and benches use it to drive the ranged merge/read paths
/// over fabricated files; production sources fetch from the cache ladder
/// or the object store instead.
pub struct BytesRangeSource {
    pub name: String,
    pub data: Bytes,
}

impl BytesRangeSource {
    pub fn new(name: impl Into<String>, data: Bytes) -> Arc<dyn VixRangeSource> {
        Arc::new(Self {
            name: name.into(),
            data: compact_bytes(data),
        })
    }
}

impl VixRangeSource for BytesRangeSource {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }

    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let result = if range.end > self.data.len() as u64 || range.start > range.end {
            Err(anyhow::anyhow!(
                "range {range:?} out of bounds for {} ({} bytes)",
                self.name,
                self.data.len()
            ))
        } else {
            Ok(self.data.slice(range.start as usize..range.end as usize))
        };
        futures::future::ready(result).boxed()
    }

    fn describe(&self) -> String {
        self.name.clone()
    }

    fn retained_bytes(&self) -> usize {
        self.data.len() + self.name.capacity() + std::mem::size_of::<Self>()
    }

    fn resident(&self, range: Range<u64>) -> Option<Bytes> {
        (range.start <= range.end && range.end <= self.data.len() as u64)
            .then(|| self.data.slice(range.start as usize..range.end as usize))
    }
}

pub trait VixRangeSource: Send + Sync + 'static {
    /// Total object size in bytes.
    fn len(&self) -> u64;

    /// Bind ephemeral IO to the caller's operation. Cached sources must
    /// remain operation-independent; the returned source is scan-local.
    fn for_current_operation(&self) -> Option<Arc<dyn VixRangeSource>> {
        None
    }

    /// Heap ownership retained by this immutable source (not transient IO).
    fn retained_bytes(&self) -> usize {
        0
    }

    /// A replacement of this source that retains only `keep` (a blob's
    /// Vortex footer window), releasing eagerly retained data bytes.
    /// `None` (the default) when this source retains nothing releasable.
    /// Called when the owning reader is demoted to a metadata-only cache
    /// tier: released bytes are re-fetched through the normal ranged
    /// paths on first use.
    fn trim_retained_tail(&self, _keep: Range<u64>) -> Option<Arc<dyn VixRangeSource>> {
        None
    }

    /// If this source wraps an eager-tail copy (e.g. `TailRangeSource`), return
    /// `(underlying_source, tail_start, tail_bytes)` so readers managing their own
    /// tail lifecycle (`VxiV2Reader`) can drop or demote the tail buffer cleanly.
    fn unwrap_retained_tail(&self) -> Option<(Arc<dyn VixRangeSource>, u64, Bytes)> {
        None
    }

    /// Whether the object is empty.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Fetch exactly the bytes of `range` (end-exclusive, within `0..len()`).
    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>>;

    /// Fetch several ranges in ONE round trip where the backend supports it
    /// (the cache ladder / S3 issue one batched request). The default chains
    /// [`VixRangeSource::fetch`] sequentially — correct everywhere, batched
    /// nowhere. Results are positional.
    fn fetch_many(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        let futs: Vec<_> = ranges.into_iter().map(|r| self.fetch(r)).collect();
        Box::pin(async move {
            let mut out = Vec::with_capacity(futs.len());
            for fut in futs {
                out.push(fut.await?);
            }
            Ok(out)
        })
    }

    /// [`VixRangeSource::fetch_many`] for sparse windows: a coalescing
    /// backend must not merge two ranges across a gap wider than `max_gap`
    /// bytes. The default ignores the bound (correct, but a coalescing
    /// source then fetches the gaps too).
    fn fetch_many_sparse(
        &self,
        ranges: Vec<Range<u64>>,
        _max_gap: u64,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        self.fetch_many(ranges)
    }

    /// A short description of the object (e.g. its storage path), used in
    /// error messages.
    fn describe(&self) -> String {
        "<vix range source>".to_string()
    }

    /// Bytes of `range` this source already holds in memory (an eager tail
    /// probe, an in-memory object), so a planner can skip IO for them.
    /// Default: nothing resident.
    fn resident(&self, _range: Range<u64>) -> Option<Bytes> {
        None
    }
}

/// Block the current thread on one `fetch_many` and validate every returned
/// length (see [`block_fetch`]; same blocking-thread contract).
pub(crate) fn block_fetch_many(
    source: &dyn VixRangeSource,
    ranges: Vec<Range<u64>>,
) -> Result<Vec<Bytes>> {
    block_fetch_many_with(source, ranges, None)
}

/// [`block_fetch_many`] for SPARSE windows: the backend may still merge
/// neighbouring ranges into one physical read, but never across a gap wider
/// than `max_gap` bytes — skip-group windows selected inside a long postings
/// record must not silently re-fetch the record between them.
pub(crate) fn block_fetch_many_sparse(
    source: &dyn VixRangeSource,
    ranges: Vec<Range<u64>>,
    max_gap: u64,
) -> Result<Vec<Bytes>> {
    block_fetch_many_with(source, ranges, Some(max_gap))
}

fn block_fetch_many_with(
    source: &dyn VixRangeSource,
    ranges: Vec<Range<u64>>,
    max_gap: Option<u64>,
) -> Result<Vec<Bytes>> {
    debug_assert!(
        !holding_decode_permit(),
        "blocking IO must not run while holding a CPU decode permit"
    );
    check_read_cancelled()?;
    for range in &ranges {
        if range.start > range.end || range.end > source.len() {
            return Err(VixError::Malformed(format!(
                "range {}..{} out of bounds for {} ({} bytes)",
                range.start,
                range.end,
                source.describe(),
                source.len()
            )));
        }
    }
    let expected: Vec<usize> = ranges.iter().map(|r| (r.end - r.start) as usize).collect();
    let bound = source.for_current_operation();
    let source = bound.as_deref().unwrap_or(source);
    let fetch = match max_gap {
        Some(max_gap) => source.fetch_many_sparse(ranges, max_gap),
        None => source.fetch_many(ranges),
    };
    let all = futures::executor::block_on(fetch).map_err(fetch_error)?;
    check_read_cancelled()?;
    if all.len() != expected.len() {
        return Err(VixError::Malformed(format!(
            "batched fetch of {} returned {} ranges, expected {}",
            source.describe(),
            all.len(),
            expected.len()
        )));
    }
    for (bytes, expected) in all.iter().zip(&expected) {
        if bytes.len() != *expected {
            return Err(VixError::Malformed(format!(
                "batched fetch of {} returned {} bytes for a {expected}-byte range",
                source.describe(),
                bytes.len()
            )));
        }
    }
    Ok(all)
}

/// Several [`block_fetch_many_sparse`] batches of one source issued together
/// (up to [`FETCH_CONCURRENCY`] in flight): one round trip for a set of
/// ranges too large for a single batch of the backend. Results are
/// positional per batch and every length is validated.
pub(crate) fn block_fetch_many_sparse_batches(
    source: &dyn VixRangeSource,
    batches: Vec<Vec<Range<u64>>>,
    max_gap: u64,
) -> Result<Vec<Vec<Bytes>>> {
    use futures::{StreamExt, TryStreamExt};
    debug_assert!(
        !holding_decode_permit(),
        "blocking IO must not run while holding a CPU decode permit"
    );
    check_read_cancelled()?;
    for range in batches.iter().flatten() {
        if range.start > range.end || range.end > source.len() {
            return Err(VixError::Malformed(format!(
                "range {}..{} out of bounds for {} ({} bytes)",
                range.start,
                range.end,
                source.describe(),
                source.len()
            )));
        }
    }
    let bound = source.for_current_operation();
    let source = bound.as_deref().unwrap_or(source);
    let reads = futures::stream::iter(batches.into_iter().map(|ranges| async move {
        check_read_cancelled()?;
        let expected: Vec<usize> = ranges.iter().map(|r| (r.end - r.start) as usize).collect();
        let all = source
            .fetch_many_sparse(ranges, max_gap)
            .await
            .map_err(fetch_error)?;
        check_read_cancelled()?;
        if all.len() != expected.len() {
            return Err(VixError::Malformed(format!(
                "batched fetch of {} returned {} ranges, expected {}",
                source.describe(),
                all.len(),
                expected.len()
            )));
        }
        for (bytes, expected) in all.iter().zip(&expected) {
            if bytes.len() != *expected {
                return Err(VixError::Malformed(format!(
                    "batched fetch of {} returned {} bytes for a {expected}-byte range",
                    source.describe(),
                    bytes.len()
                )));
            }
        }
        Ok(all)
    }))
    .buffered(FETCH_CONCURRENCY)
    .try_collect();
    futures::executor::block_on(reads)
}

/// Block the current thread on two independent fetches of two objects
/// issued concurrently — ONE round trip for a data/sidecar tail pair — and
/// validate both lengths (same blocking-thread contract as [`block_fetch`]).
pub(crate) fn block_fetch_pair(
    first: &dyn VixRangeSource,
    first_range: Range<u64>,
    second: &dyn VixRangeSource,
    second_range: Range<u64>,
) -> Result<(Bytes, Bytes)> {
    let mut fetched = block_fetch_bundle(vec![
        (first, vec![first_range]),
        (second, vec![second_range]),
    ])?
    .into_iter();
    let mut next = || {
        fetched
            .next()
            .and_then(|mut batch| batch.pop())
            .expect("bundle validated two single-range batches")
    };
    Ok((next(), next()))
}

/// Concurrent range fetches one operation keeps in flight against one
/// object: the vortex IO bridge's `concurrency`, and the fan-out of the
/// scalar/bundle helpers below. Reads issued within one such wave cost one
/// round trip of latency together.
/// Default concurrent range fetches per file/operation (raised 8 -> 64 to saturate
/// 15 Gbps S3 and 16k-IOPS EBS/NVMe without serializing multi-range waves).
pub(crate) const FETCH_CONCURRENCY: usize = 64;

/// Fetch planned disjoint metadata windows concurrently without offering
/// their gaps to a downstream `fetch_many` coalescer.
pub(crate) fn block_fetch_separate(
    source: &dyn VixRangeSource,
    ranges: Vec<Range<u64>>,
) -> Result<Vec<Bytes>> {
    Ok(block_fetch_bundle(
        ranges
            .into_iter()
            .map(|range| (source, vec![range]))
            .collect(),
    )?
    .into_iter()
    .map(|mut batch| batch.remove(0))
    .collect())
}

/// Block the current thread on several `fetch_many` batches — each on its
/// own source, each free to be gap-coalesced by that source's backend, all
/// issued concurrently (up to [`FETCH_CONCURRENCY`] in flight) — so one
/// round trip carries a coalescable batch AND exact windows that must never
/// be offered to a coalescer (a single-range batch). Results are positional
/// per batch and every length is validated.
pub(crate) fn block_fetch_bundle(
    batches: Vec<(&dyn VixRangeSource, Vec<Range<u64>>)>,
) -> Result<Vec<Vec<Bytes>>> {
    use futures::{StreamExt, TryStreamExt};
    check_read_cancelled()?;
    for (source, ranges) in &batches {
        for range in ranges {
            if range.start > range.end || range.end > source.len() {
                return Err(VixError::Malformed(format!(
                    "range {}..{} out of bounds for {} ({} bytes)",
                    range.start,
                    range.end,
                    source.describe(),
                    source.len(),
                )));
            }
        }
    }
    let bound: Vec<Option<Arc<dyn VixRangeSource>>> = batches
        .iter()
        .map(|(source, _)| source.for_current_operation())
        .collect();
    let reads = futures::stream::iter(batches.into_iter().zip(&bound).map(
        |((source, ranges), bound)| async move {
            let source = bound.as_deref().unwrap_or(source);
            check_read_cancelled()?;
            let expected: Vec<usize> = ranges.iter().map(|r| (r.end - r.start) as usize).collect();
            let all = source.fetch_many(ranges).await.map_err(fetch_error)?;
            check_read_cancelled()?;
            if all.len() != expected.len() {
                return Err(VixError::Malformed(format!(
                    "batched fetch of {} returned {} ranges, expected {}",
                    source.describe(),
                    all.len(),
                    expected.len()
                )));
            }
            for (bytes, expected) in all.iter().zip(&expected) {
                if bytes.len() != *expected {
                    return Err(VixError::Malformed(format!(
                        "batched fetch of {} returned {} bytes for a {expected}-byte range",
                        source.describe(),
                        bytes.len()
                    )));
                }
            }
            Ok(all)
        },
    ))
    .buffered(FETCH_CONCURRENCY)
    .try_collect();
    futures::executor::block_on(reads)
}

/// Block the current thread on one `fetch` and validate the returned length.
///
/// Only used from the synchronous reader entry points, which by contract run
/// on blocking threads (never on an async executor).
pub(crate) fn block_fetch(source: &dyn VixRangeSource, range: Range<u64>) -> Result<Bytes> {
    debug_assert!(
        !holding_decode_permit(),
        "blocking IO must not run while holding a CPU decode permit"
    );
    check_read_cancelled()?;
    if range.start > range.end || range.end > source.len() {
        return Err(VixError::Malformed(format!(
            "range {}..{} out of bounds for {} ({} bytes)",
            range.start,
            range.end,
            source.describe(),
            source.len()
        )));
    }
    let expected = (range.end - range.start) as usize;
    let bound = source.for_current_operation();
    let source = bound.as_deref().unwrap_or(source);
    let bytes = futures::executor::block_on(source.fetch(range.clone())).map_err(fetch_error)?;
    check_read_cancelled()?;
    if bytes.len() != expected {
        return Err(VixError::Malformed(format!(
            "fetch {}..{} of {} returned {} bytes, expected {expected}",
            range.start,
            range.end,
            source.describe(),
            bytes.len()
        )));
    }
    Ok(bytes)
}

/// A byte window of a [`VixRangeSource`] (one puffin blob), lazily opened as
/// a Vortex file. Only immutable encoded footer ranges survive an open.
/// Native footer/layout objects belong to the operation that decodes them.
pub(crate) struct RangedBlob {
    pub source: Arc<dyn VixRangeSource>,
    /// Absolute byte range of the blob inside the source object.
    pub range: Range<u64>,
    footer: Arc<FooterState>,
    /// Initial footer read of the first open, when the caller knows the
    /// layout is larger than [`VORTEX_FOOTER_INITIAL_READ_BYTES`] (the docs
    /// blob of a wide file); `None` = the adaptive default.
    initial_read: Option<u64>,
}

struct FooterState {
    ranges: OnceLock<Vec<(Range<u64>, FooterBytes)>>,
    memory: OnceLock<Arc<crate::reader::ReaderMemory>>,
}

/// Retain only the compact payload; decoded owners carry operation reservations.
#[derive(Clone)]
struct FooterBytes {
    bytes: Bytes,
    decoded_len: Option<usize>,
}
impl FooterBytes {
    fn new(bytes: Bytes) -> Self {
        Self::with_compression(bytes, crate::reader_compact::settings().compact_footer)
    }
    fn with_compression(bytes: Bytes, enabled: bool) -> Self {
        if enabled
            && bytes.len() >= 4096
            && let Ok(encoded) = zstd::bulk::compress(&bytes, 1)
            && encoded.len() < bytes.len() - bytes.len().div_ceil(10)
        {
            return Self {
                bytes: Bytes::copy_from_slice(&encoded),
                decoded_len: Some(bytes.len()),
            };
        }
        Self {
            bytes,
            decoded_len: None,
        }
    }
    fn len(&self) -> usize {
        self.bytes.len()
    }
    fn decode(
        &self,
        memory: &Arc<crate::reader::ReaderMemory>,
        operation: Option<&dyn VixReadOperation>,
    ) -> VortexResult<Bytes> {
        let Some(len) = self.decoded_len else {
            return Ok(self.bytes.clone());
        };
        if operation.is_some_and(|op| op.is_cancelled()) {
            return Err(vortex_err!(External: VixError::Cancelled));
        }
        // Reserve a conservative 1 MiB transient zstd workspace envelope.
        let pending = memory
            .reserve_with(len.saturating_add(1024 * 1024), |owned| {
                check_operation_memory(operation, owned)
            })
            .map_err(|e| vortex_err!(External: e))?;
        let decoded =
            zstd::bulk::decompress(&self.bytes, len).map_err(|e| vortex_err!(External: e))?;
        if decoded.len() != len {
            return Err(vortex_err!("compressed footer length mismatch"));
        }
        struct Owned {
            bytes: Vec<u8>,
            _pending: crate::reader::PendingMemory,
        }
        impl AsRef<[u8]> for Owned {
            fn as_ref(&self) -> &[u8] {
                &self.bytes
            }
        }
        Ok(Bytes::from_owner(Owned {
            bytes: decoded,
            _pending: pending,
        }))
    }
}

/// A weak identity keeps the allocation address unique without retaining bytes.
pub(crate) struct FooterIdentity(Weak<FooterState>);

impl FooterState {
    fn retained_bytes(ranges: &Vec<(Range<u64>, FooterBytes)>) -> usize {
        ranges.capacity() * std::mem::size_of::<(Range<u64>, FooterBytes)>()
            + ranges
                .iter()
                .map(|(_, bytes)| bytes.len() + 4 * std::mem::size_of::<usize>())
                .sum::<usize>()
    }

    /// The retained footer window `[start, blob_end)`: the recorded
    /// ranges are one contiguous suffix (the open's initial read plus any
    /// `NeedMoreData` prefixes, trimmed to what the parse consumes). The
    /// window's length is exactly what a later open must pass to
    /// `VortexOpenOptions::with_initial_read_size` so its initial suffix
    /// read is served entirely from `ranges` — zero fetches, no
    /// `NeedMoreData` prefix. `None` when nothing is cached yet or the
    /// recorded ranges are not a contiguous suffix ending at the blob end
    /// (only contrived non-open recordings; callers then keep today's
    /// 256 KiB-window behaviour).
    fn window(&self, blob_end: u64) -> Option<Range<u64>> {
        let ranges = self.ranges.get()?;
        let mut start = blob_end;
        for (range, _) in ranges.iter().rev() {
            if range.end != start {
                return None;
            }
            start = range.start;
        }
        (start < blob_end).then(|| start..blob_end)
    }
}

/// Reuse every covered byte, including a request that only partly overlaps
/// the encoded footer. Missing windows alone reach the underlying source.
async fn fetch_footer_range(
    source: &dyn VixRangeSource,
    footer: &FooterState,
    range: Range<u64>,
    operation: Option<&dyn VixReadOperation>,
    account_payload: bool,
) -> VortexResult<Bytes> {
    let Some(ranges) = footer.ranges.get() else {
        return fetch_native_range(source, range, operation, account_payload).await;
    };
    if let Some((cached, bytes)) = ranges
        .iter()
        .find(|(cached, _)| cached.start <= range.start && range.end <= cached.end)
    {
        let memory = footer
            .memory
            .get()
            .cloned()
            .unwrap_or_else(current_reader_memory);
        let bytes = bytes.decode(&memory, operation)?;
        return Ok(
            bytes.slice((range.start - cached.start) as usize..(range.end - cached.start) as usize)
        );
    }
    if !ranges
        .iter()
        .any(|(cached, _)| cached.start < range.end && range.start < cached.end)
    {
        return fetch_native_range(source, range, operation, account_payload).await;
    }
    let mut bytes = BytesMut::with_capacity((range.end - range.start) as usize);
    let mut offset = range.start;
    for (cached, data) in ranges {
        if cached.end <= offset || cached.start >= range.end {
            continue;
        }
        if offset < cached.start {
            bytes.extend_from_slice(
                &fetch_native_range(source, offset..cached.start, operation, account_payload)
                    .await?,
            );
            offset = cached.start;
        }
        let end = cached.end.min(range.end);
        let memory = footer
            .memory
            .get()
            .cloned()
            .unwrap_or_else(current_reader_memory);
        let decoded = data.decode(&memory, operation)?;
        bytes.extend_from_slice(
            &decoded[(offset - cached.start) as usize..(end - cached.start) as usize],
        );
        offset = end;
    }
    if offset < range.end {
        bytes.extend_from_slice(
            &fetch_native_range(source, offset..range.end, operation, account_payload).await?,
        );
    }
    let bytes = bytes.freeze();
    if account_payload {
        own_io_bytes(bytes, operation).map_err(|error| vortex_err!(External: error))
    } else {
        Ok(bytes)
    }
}

async fn fetch_native_range(
    source: &dyn VixRangeSource,
    range: Range<u64>,
    operation: Option<&dyn VixReadOperation>,
    account_payload: bool,
) -> VortexResult<Bytes> {
    if operation.is_some_and(|op| op.is_cancelled()) {
        return Err(vortex_err!(External: VixError::Cancelled));
    }
    if let Some(bytes) = source.resident(range.clone()) {
        return Ok(bytes);
    }
    // Admit the payload before the backend allocates it: a fetch holds its
    // whole buffer while in flight, so charging only on return would let
    // concurrent reads exceed the pool unseen.
    let charge = if account_payload {
        operation
            .map(|op| op.reserve_io((range.end - range.start) as usize))
            .transpose()
            .map_err(|error| vortex_err!(External: error))?
            .flatten()
    } else {
        None
    };
    let bytes = source
        .fetch(range.clone())
        .await
        .map_err(|error| vortex_err!(External: VixError::Callback(error)))?;
    if operation.is_some_and(|op| op.is_cancelled()) {
        return Err(vortex_err!(External: VixError::Cancelled));
    }
    if bytes.len() as u64 != range.end - range.start {
        return Err(vortex_err!(
            "fetch {range:?} of {} returned {} bytes",
            source.describe(),
            bytes.len()
        ));
    }
    Ok(match charge {
        Some(charge) => Bytes::from_owner(OwnedIoBytes {
            bytes,
            _charge: charge,
        }),
        None => bytes,
    })
}

impl RangedBlob {
    pub fn new(source: Arc<dyn VixRangeSource>, range: Range<u64>) -> Self {
        Self {
            source,
            range,
            footer: Arc::new(FooterState {
                ranges: OnceLock::new(),
                memory: OnceLock::new(),
            }),
            initial_read: None,
        }
    }

    /// [`Self::new`] whose first open reads `initial_read` bytes of footer
    /// (clamped to the blob) instead of the adaptive default — one round
    /// trip for a layout the caller knows to be larger than the default
    /// window (a 2,000-column docs blob's layout is ~1 MB: 256 KiB probe +
    /// `NeedMoreData` prefix = two trips, the same bytes).
    pub fn with_initial_read(
        source: Arc<dyn VixRangeSource>,
        range: Range<u64>,
        initial_read: u64,
    ) -> Self {
        Self {
            initial_read: Some(initial_read),
            ..Self::new(source, range)
        }
    }

    pub(crate) fn configure_docs_footer(&mut self, config: crate::docs_footer::DocsFooterConfig) {
        self.initial_read = config.initial_read();
    }

    /// Blob length in bytes.
    pub fn len(&self) -> u64 {
        self.range.end - self.range.start
    }

    pub(crate) fn footer_identity(&self) -> FooterIdentity {
        FooterIdentity(Arc::downgrade(&self.footer))
    }

    pub(crate) fn has_footer_identity(&self, identity: &FooterIdentity) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.footer), identity.0.as_ptr())
    }

    /// Identity of this blob for operation-scoped prefetch registration:
    /// the footer state is unique per blob handle and stable for its life.
    fn prefetch_id(&self) -> usize {
        Arc::as_ptr(&self.footer) as *const () as usize
    }

    /// Register `windows` for reads of THIS blob on the current thread until
    /// the returned scope drops (nested scopes restore their predecessor).
    pub(crate) fn prefetch_scope(&self, windows: Arc<PrefetchedWindows>) -> PrefetchScope {
        PrefetchScope(PREFETCHED.with(|slot| slot.replace(Some((self.prefetch_id(), windows)))))
    }

    /// Whether an open already retained this blob's encoded Vortex footer.
    pub(crate) fn footer_cached(&self) -> bool {
        self.footer.ranges.get().is_some()
    }

    /// Absolute window of the initial Vortex footer read an open performs
    /// ([`Self::footer_initial_read_bytes`] from the blob end) — or, once an
    /// open retained this blob's footer, exactly the RETAINED suffix
    /// ([`FooterState::window`], at most the initial window). Planning
    /// (`prefetch_field_bundle`, tail-residency checks) must fetch what is
    /// actually retained: the retained state serves a later open with
    /// `with_initial_read_size(retained_len)`, so no path ever re-fetches
    /// the footer of an opened blob.
    pub(crate) fn footer_window(&self) -> Range<u64> {
        self.footer
            .window(self.range.end)
            .unwrap_or_else(|| self.range.end - self.footer_initial_read_bytes()..self.range.end)
    }

    /// Byte length a later open passes to
    /// `VortexOpenOptions::with_initial_read_size` (vortex hard-floors it at
    /// `MAX_POSTSCRIPT_SIZE + EOF`): the retained window once cached; else
    /// the longest suffix of up to [`VORTEX_FOOTER_INITIAL_READ_BYTES`] the
    /// source already holds (the eager tail), as long as it covers the
    /// postscript — a sidecar whose `dict` and puffin footer push the
    /// `terms` footer a few tens of KB past the 768 KiB tail then opens
    /// from the resident bytes and pays a prefix read only when the layout
    /// really is larger (vortex `NeedMoreData`), instead of one unconditional
    /// 256 KiB remote read; else the full initial window (one remote read
    /// either way, so take everything).
    pub(crate) fn footer_initial_read_bytes(&self) -> u64 {
        if let Some(window) = self.footer.window(self.range.end) {
            return window.end - window.start;
        }
        if let Some(initial) = self.initial_read {
            return self.len().min(initial);
        }
        let full = self.len().min(VORTEX_FOOTER_INITIAL_READ_BYTES);
        if self
            .source
            .resident(self.range.end - full..self.range.end)
            .is_some()
        {
            return full;
        }
        // probe shrinking suffixes down to the postscript-sized minimum
        const STEP: u64 = 32 * 1024;
        let floor = self.len().min(VORTEX_FOOTER_READ_BYTES);
        let mut size = full.saturating_sub(STEP) / STEP * STEP;
        while size >= floor {
            if self
                .source
                .resident(self.range.end - size..self.range.end)
                .is_some()
            {
                return size;
            }
            size -= STEP;
        }
        if floor < full
            && self
                .source
                .resident(self.range.end - floor..self.range.end)
                .is_some()
        {
            return floor;
        }
        full
    }

    /// Absolute window a demoted reader must keep servable without IO:
    /// the RETAINED footer window of an opened blob (its exact bounds are
    /// published for tests and planning), else the postscript-sized
    /// eager-tail suffix. An opened blob's footer state serves this whole
    /// window with zero IO.
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) fn retained_footer_window(&self) -> Range<u64> {
        self.footer.window(self.range.end).unwrap_or_else(|| {
            self.range.end - self.len().min(VORTEX_FOOTER_READ_BYTES)..self.range.end
        })
    }

    /// Demote the underlying source to metadata-only retention: keep the
    /// blob's Vortex footer window servable, release retained eager-tail
    /// data bytes. Returns the released bytes (0 when nothing changed).
    ///
    /// An OPENED blob keeps nothing in the source: the retained footer
    /// state serves the whole footer window (data bytes re-fetch on
    /// demand, the demote contract). An unopened blob keeps the
    /// postscript-sized suffix through the eager tail, exactly as before.
    pub(crate) fn trim_retained_tail(&mut self) -> usize {
        let keep = if self.footer_cached() {
            self.range.end..self.range.end
        } else {
            self.range.end - self.len().min(VORTEX_FOOTER_READ_BYTES)..self.range.end
        };
        let before = self.source.retained_bytes();
        let Some(trimmed) = self.source.trim_retained_tail(keep) else {
            return 0;
        };
        self.source = trimmed;
        before.saturating_sub(self.source.retained_bytes())
    }

    /// Whether the footer window is servable without IO: retained by an
    /// earlier open (the cached window always covers the initial read a
    /// later open performs — they are the same suffix), held by the source
    /// (eager tail), or prefetched on this thread.
    pub(crate) fn footer_resident(&self) -> bool {
        if self.footer_cached() {
            return true;
        }
        let window = self.footer_window();
        if self.source.resident(window.clone()).is_some() {
            return true;
        }
        PREFETCHED.with(|slot| {
            slot.borrow()
                .as_ref()
                .is_some_and(|(id, windows)| *id == self.prefetch_id() && windows.covers(&window))
        })
    }

    /// Attached during reader construction, before the reader is shared.
    pub(crate) fn track_memory(&self, memory: Arc<crate::reader::ReaderMemory>) {
        if self.footer.memory.set(Arc::clone(&memory)).is_ok() {
            memory.add(std::mem::size_of::<FooterState>() + 2 * std::mem::size_of::<usize>());
            if let Some(ranges) = self.footer.ranges.get() {
                memory.add(FooterState::retained_bytes(ranges));
            }
        }
    }

    /// The vortex IO bridge over this window.
    pub fn read_at(&self) -> BlobReadAt {
        BlobReadAt {
            source: self
                .source
                .for_current_operation()
                .unwrap_or_else(|| Arc::clone(&self.source)),
            range: self.range.clone(),
            operation: current_read_operation(),
            footer: Arc::clone(&self.footer),
            coalesce_distance: COALESCE_DISTANCE.with(Cell::get),
            opening_memory: None,
            prefetched: PREFETCHED.with(|slot| {
                slot.borrow()
                    .as_ref()
                    .filter(|(id, _)| *id == self.prefetch_id())
                    .map(|(_, windows)| Arc::clone(windows))
            }),
        }
    }

    pub(crate) fn opening_read_at(&self) -> (BlobReadAt, Arc<OpeningMemory>) {
        let opening = Arc::new(OpeningMemory {
            memory: self.reader_memory(),
            footer: Arc::clone(&self.footer),
            blob_end: self.range.end,
            blob_start: self.range.start,
            state: parking_lot::Mutex::new(OpeningState {
                active: true,
                pending: None,
                ranges: Vec::new(),
            }),
        });
        let mut read = self.read_at();
        read.opening_memory = Some(Arc::clone(&opening));
        (read, opening)
    }

    pub(crate) fn reader_memory(&self) -> Arc<crate::reader::ReaderMemory> {
        self.footer
            .memory
            .get()
            .cloned()
            .unwrap_or_else(current_reader_memory)
    }
}

impl fmt::Debug for RangedBlob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RangedBlob")
            .field("source", &self.source.describe())
            .field("range", &self.range)
            .field("footer_cached", &self.footer.ranges.get().is_some())
            .finish()
    }
}

/// Captured only by an ephemeral native IO bridge. Disable immediately after
/// footer open so segment scans never turn historical IO into owned memory.
pub(crate) struct OpeningMemory {
    memory: Arc<crate::reader::ReaderMemory>,
    footer: Arc<FooterState>,
    /// Absolute end offset of the blob: the retained footer window is a
    /// suffix `[consumed_start, blob_end)`.
    blob_end: u64,
    /// Absolute Puffin object offset; postscript offsets are blob-relative.
    blob_start: u64,
    state: parking_lot::Mutex<OpeningState>,
}

struct OpeningState {
    active: bool,
    // Drop encoded buffers before releasing their opening reservation.
    ranges: Vec<(Range<u64>, Bytes)>,
    pending: Option<crate::reader::PendingMemory>,
}

impl OpeningMemory {
    fn reserve(&self, length: usize, operation: Option<&dyn VixReadOperation>) -> Result<bool> {
        let mut state = self.state.lock();
        if !state.active {
            return Ok(false);
        }
        let pending = self
            .memory
            .reserve_with(crate::container::footer_memory_bound(length), |owned| {
                check_operation_memory(operation, owned)
            })?;
        state.pending = Some(match state.pending.take() {
            Some(previous) => previous.merge(pending),
            None => pending,
        });
        Ok(true)
    }

    fn retain(&self, range: Range<u64>, bytes: Bytes) -> Bytes {
        if self.footer.ranges.get().is_some() {
            return bytes;
        }
        // The recorded window list is transient (dropped at `finish`) and
        // may pin its fetch owner until then; trimming/compaction happens
        // once in `finish`/`trim_to_consumed_suffix`, on the suffix that is
        // actually retained.
        self.state.lock().ranges.push((range, bytes.clone()));
        bytes
    }

    pub(crate) fn finish(&self) -> Option<crate::reader::PendingMemory> {
        let mut state = self.state.lock();
        state.active = false;
        let mut ranges = std::mem::take(&mut state.ranges);
        if !ranges.is_empty() {
            ranges.sort_unstable_by_key(|(range, _)| range.start);
            // Trim the fetched window to the single suffix the Vortex
            // footer parse actually consumes: [consumed_start, blob_end)
            // with consumed_start = min(dtype?, layout, stats?, footer)
            // segment offset from the postscript, floored at the
            // postscript-sized suffix a Vortex open's initial read is
            // hard-floored to. The retained window then serves every later
            // open's initial read in full (see
            // [`RangedBlob::footer_initial_read_bytes`]) while the unused
            // prefix of the 256 KiB window is released. Any parse failure
            // keeps the whole recorded window — today's behaviour, with
            // each kept range COMPACTED so it cannot pin its fetch owner
            // (e.g. a tail-resident slice) beyond the request.
            let retained =
                match Self::trim_to_consumed_suffix(&ranges, self.blob_start, self.blob_end) {
                    Some(trimmed) => trimmed,
                    None => ranges
                        .into_iter()
                        .map(|(range, bytes)| (range, compact_bytes(bytes)))
                        .collect(),
                };
            let retained: Vec<_> = retained
                .into_iter()
                .map(|(range, bytes)| (range, FooterBytes::new(bytes)))
                .collect();
            if self.footer.ranges.set(retained.clone()).is_ok()
                && let Some(memory) = self.footer.memory.get()
            {
                memory.add(FooterState::retained_bytes(&retained));
                memory.notify();
            }
        }
        state.pending.take()
    }

    /// Coalesce the open's recorded ranges into the single consumed suffix
    /// `[consumed_start, blob_end)`, `None` on any postscript parse error
    /// (the caller keeps the recorded window unchanged then). The recorded
    /// ranges are suffix-shaped (the open's initial read plus any
    /// `NeedMoreData` prefixes), so the trim only drops an unused PREFIX.
    fn trim_to_consumed_suffix(
        ranges: &[(Range<u64>, Bytes)],
        blob_start: u64,
        blob_end: u64,
    ) -> Option<Vec<(Range<u64>, Bytes)>> {
        let (tail_range, tail) = ranges.last()?;
        // The open must have read through the blob end (EOF marker).
        if tail_range.end != blob_end {
            return None;
        }
        let eof = vortex::file::EOF_SIZE;
        let tail = tail.as_ref();
        if tail.len() < eof {
            return None;
        }
        // EOF record: [version u16][ps_size u16][magic 4]; the postscript
        // flatbuffer sits directly before it.
        let ps_len = u16::from_le_bytes(
            tail[tail.len() - eof + 2..tail.len() - eof + 4]
                .try_into()
                .ok()?,
        ) as usize;
        if tail.len() < ps_len + eof {
            return None;
        }
        // Drive vortex's own deserializer over the postscript+EOF suffix:
        // the FIRST step either errors (corrupt postscript — keep the
        // window) or reports `NeedMoreData { offset }` — exactly the first
        // consumed byte (min of the dtype/layout/stats/footer segment
        // offsets, no segment parsing). `Done` cannot occur for a
        // well-formed blob (the segments precede the postscript).
        let ps_eof = ByteBuffer::copy_from(&tail[tail.len() - ps_len - eof..]);
        let mut deserializer = Footer::deserializer(ps_eof, VortexSession::empty())
            .with_size(blob_end.checked_sub(blob_start)?);
        let consumed_start = match deserializer.deserialize() {
            Ok(DeserializeStep::NeedMoreData { offset, .. }) => offset.checked_add(blob_start)?,
            _ => return None,
        };
        // Floor at the postscript-sized suffix (vortex hard-floors an
        // open's initial read to MAX_POSTSCRIPT_SIZE + EOF) and clamp into
        // the recorded window: never retain bytes the open did not read.
        let floor = blob_end.saturating_sub(VORTEX_FOOTER_READ_BYTES);
        let window_start = ranges.first()?.0.start;
        let start = consumed_start.min(floor).max(window_start);
        if !(window_start <= start && start < blob_end) {
            return None;
        }
        // Copy the suffix out of the recorded windows (they may be several
        // adjacent ranges); a gap before `blob_end` keeps the full window.
        let mut suffix = BytesMut::with_capacity((blob_end - start) as usize);
        let mut offset = start;
        for (range, bytes) in ranges {
            if range.end <= offset {
                continue;
            }
            if range.start > offset {
                return None;
            }
            let end = range.end.min(blob_end);
            suffix.extend_from_slice(
                &bytes[(offset - range.start) as usize..(end - range.start) as usize],
            );
            offset = end;
        }
        if offset != blob_end {
            return None;
        }
        let bytes = compact_bytes(suffix.freeze());
        debug_assert_eq!(bytes.len() as u64, blob_end - start);
        Some(vec![(start..blob_end, bytes)])
    }
}

/// The postscript-sized suffix of a blob (its maximum postscript plus the
/// EOF marker): the minimum window a Vortex open reads (its hard floor on
/// `initial_read_size`) and — for a blob never opened — the window a
/// demoted reader keeps servable through the eager tail (see
/// [`RangedBlob::trim_retained_tail`]; an OPENED blob's retained footer
/// state supersedes the tail copy entirely).
pub(crate) const VORTEX_FOOTER_READ_BYTES: u64 =
    vortex::file::MAX_POSTSCRIPT_SIZE as u64 + vortex::file::EOF_SIZE as u64;

/// The initial footer read an open performs and the field-scoped prefetch
/// bundle fetches: one 256 KiB suffix read covers the postscript AND the
/// serialized layout of prod-sized terms/docs blobs, eliminating the
/// sequential `NeedMoreData` prefix read the 64 KiB postscript window paid
/// (39-167 KB on prod sidecars). Clamped to the blob length; a blob whose
/// whole footer window lies inside the eager tail still opens without IO.
/// Byte cost, not a format: only the FETCHED window grows — the retained
/// footer state stores just the consumed suffix of it (see
/// [`OpeningMemory::finish`]).
pub(crate) const VORTEX_FOOTER_INITIAL_READ_BYTES: u64 = 256 * 1024;

/// [`VortexReadAt`] over a byte window of a [`VixRangeSource`]: every read
/// adds the window base offset and goes through `fetch`.
#[derive(Clone)]
pub(crate) struct BlobReadAt {
    source: Arc<dyn VixRangeSource>,
    range: Range<u64>,
    operation: Option<Arc<dyn VixReadOperation>>,
    footer: Arc<FooterState>,
    coalesce_distance: Option<u64>,
    opening_memory: Option<Arc<OpeningMemory>>,
    /// Operation-scoped windows registered for this blob, consulted before
    /// the retained footer and the source.
    prefetched: Option<Arc<PrefetchedWindows>>,
}

impl VortexReadAt for BlobReadAt {
    fn concurrency(&self) -> usize {
        FETCH_CONCURRENCY
    }

    /// Count-only scans merge adjacent segments without fetching intervening
    /// postings; ordinary scans retain the object-storage coalescing policy.
    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        let mut config = CoalesceConfig::object_storage();
        if let Some(distance) = self.coalesce_distance {
            config.distance = distance;
        }
        Some(config)
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let len = self.range.end - self.range.start;
        async move { Ok(len) }.boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let window = self.range.clone();
        let describe = self.source.describe();
        let Some(start) = window.start.checked_add(offset) else {
            return async { Err(vortex_err!("blob read offset overflow")) }.boxed();
        };
        let Some(end) = start.checked_add(length as u64) else {
            return async { Err(vortex_err!("blob read length overflow")) }.boxed();
        };
        if end > window.end {
            return async move {
                Err(vortex_err!(
                    "blob read {offset}..{} out of bounds for a {}-byte blob of {describe}",
                    offset + length as u64,
                    window.end - window.start
                ))
            }
            .boxed();
        }
        let operation = self.operation.clone();
        if operation.as_ref().is_some_and(|op| op.is_cancelled()) {
            return async { Err(vortex_err!(External: VixError::Cancelled)) }.boxed();
        }
        // Admission precedes even creation of the backend future: some sources
        // dispatch physical IO synchronously from fetch().
        let opening = match &self.opening_memory {
            Some(memory) => match memory.reserve(length, operation.as_deref()) {
                Ok(opening) => opening,
                Err(error) => return async move { Err(vortex_err!(External: error)) }.boxed(),
            },
            None => false,
        };
        let source = Arc::clone(&self.source);
        let footer = Arc::clone(&self.footer);
        let opening_memory = self.opening_memory.clone();
        let prefetched = self.prefetched.clone();
        async move {
            if operation.as_ref().is_some_and(|op| op.is_cancelled()) {
                return Err(vortex_err!(External: VixError::Cancelled));
            }
            let bytes = match prefetched
                .as_ref()
                .and_then(|windows| windows.covering(&(start..end)))
            {
                Some(bytes) => bytes,
                None => {
                    let bytes = fetch_footer_range(
                        source.as_ref(),
                        &footer,
                        start..end,
                        operation.as_deref(),
                        !opening,
                    )
                    .await?;
                    // a recording window set keeps what this scan fetched for
                    // the scans that follow it on the same handle
                    if let Some(windows) = prefetched
                        .as_ref()
                        .filter(|w| w.records() && (!opening || w.memo.is_none()))
                    {
                        // Opening reads are admitted by OpeningMemory, so a
                        // merged copy of them does not take a second IO charge.
                        let charge_to = if opening { None } else { operation.as_deref() };
                        windows
                            .add_with_operation(start..end, bytes.clone(), charge_to)
                            .map_err(|error| vortex_err!(External: error))?;
                    }
                    bytes
                }
            };
            if operation.as_ref().is_some_and(|op| op.is_cancelled()) {
                return Err(vortex_err!(External: VixError::Cancelled));
            }
            if bytes.len() != length {
                return Err(vortex_err!(
                    "fetch {start}..{end} of {describe} returned {} bytes, expected {length}",
                    bytes.len()
                ));
            }
            let bytes = if opening {
                opening_memory
                    .as_ref()
                    .expect("active opening")
                    .retain(start..end, bytes)
            } else {
                bytes
            };
            let buffer = ByteBuffer::from(bytes);
            // aligned() copies when needed. Keep the new allocation's charge
            // on the aligned buffer, not on the discarded unaligned input.
            let buffer = if !opening && !buffer.is_aligned(alignment) {
                let charge = operation
                    .as_deref()
                    .map(|op| op.reserve_io(length))
                    .transpose()
                    .map_err(|error| vortex_err!(External: error))?
                    .flatten();
                let buffer = buffer.aligned(alignment);
                match charge {
                    Some(charge) => ByteBuffer::from(Bytes::from_owner(OwnedIoBytes {
                        bytes: buffer,
                        _charge: charge,
                    }))
                    .aligned(alignment),
                    None => buffer,
                }
            } else {
                buffer.aligned(alignment)
            };
            Ok(BufferHandle::new_host(buffer))
        }
        .boxed()
    }
}

// Shared cached state contains bytes only; operation-local bridges also
// cross native runtime threads.
fn _assert_send_sync() {
    fn assert<T: Send + Sync>() {}
    assert::<RangedBlob>();
    assert::<BlobReadAt>();
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    struct MemoSource {
        reads: parking_lot::Mutex<Vec<Range<u64>>>,
        value: u8,
    }

    impl VixRangeSource for MemoSource {
        fn len(&self) -> u64 {
            1024
        }
        fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            self.reads.lock().push(range.clone());
            futures::future::ready(Ok(Bytes::from(vec![
                self.value;
                (range.end - range.start) as usize
            ])))
            .boxed()
        }
    }

    fn memo_read(blob: &RangedBlob, offset: u64) {
        let bytes =
            futures::executor::block_on(blob.read_at().read_at(offset, 32, Alignment::none()))
                .unwrap()
                .unwrap_host();
        assert_eq!(bytes.len(), 32);
    }

    fn memo_accounted(memory: &Arc<crate::reader::ReaderMemory>) -> usize {
        let mut total = 0;
        let _pending = memory
            .reserve_with(0, |owned| {
                total = owned;
                Ok(())
            })
            .unwrap();
        total
    }

    #[test]
    fn bounded_memo_reads_each_range_once_and_restores_nested_scopes() {
        let memory = Arc::new(crate::reader::ReaderMemory::new());
        let baseline = memo_accounted(&memory);
        let source = Arc::new(MemoSource {
            reads: parking_lot::Mutex::new(Vec::new()),
            value: 7,
        });
        let blob = RangedBlob::new(source.clone(), 0..1024);
        let other = RangedBlob::new(source.clone(), 0..1024);
        let windows = PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
            .unwrap()
            .unwrap();
        {
            let _scope = blob.prefetch_scope(windows.clone());
            for offset in [0, 32, 0, 32] {
                memo_read(&blob, offset);
            }
            assert_eq!(*source.reads.lock(), vec![0..32, 32..64]);
            assert_eq!(windows.covering(&(8..16)).unwrap().as_ref(), &[7; 8]);
            let nested = PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
                .unwrap()
                .unwrap();
            {
                let _nested = other.prefetch_scope(nested);
                memo_read(&other, 0);
                memo_read(&other, 0);
            }
            memo_read(&blob, 0);
            assert_eq!(source.reads.lock().len(), 3);
        }
        assert!(memo_accounted(&memory) > baseline);
        drop(windows);
        assert_eq!(memo_accounted(&memory), baseline);
        memo_read(&blob, 0);
        assert_eq!(source.reads.lock().len(), 4, "no cross-evaluation reuse");
    }

    #[test]
    fn bounded_memo_byte_and_entry_limits_reread_without_error() {
        for entry_limit in [true, false] {
            let memory = Arc::new(crate::reader::ReaderMemory::new());
            let entries = if entry_limit { 1 } else { 8 };
            let metadata = PrefetchedWindows::bounded_recording(memory.clone(), 4096, entries)
                .unwrap()
                .unwrap()
                .memo
                .as_ref()
                .unwrap()
                .state
                .lock()
                .bytes;
            let max_bytes = if entry_limit {
                4096
            } else {
                metadata + 32 + BoundedReadMemo::PAYLOAD_OVERHEAD
            };
            let source = Arc::new(MemoSource {
                reads: parking_lot::Mutex::new(Vec::new()),
                value: 7,
            });
            let blob = RangedBlob::new(source.clone(), 0..1024);
            let windows = PrefetchedWindows::bounded_recording(memory, max_bytes, entries)
                .unwrap()
                .unwrap();
            let _scope = blob.prefetch_scope(windows.clone());
            for offset in [0, 32, 0, 32] {
                memo_read(&blob, offset);
            }
            assert_eq!(*source.reads.lock(), vec![0..32, 32..64, 32..64]);
            assert_eq!(windows.covering(&(0..32)).unwrap().as_ref(), &[7; 32]);
            assert!(windows.covering(&(32..64)).is_none());
            assert!(windows.memo.as_ref().unwrap().state.lock().bytes <= max_bytes);
        }
    }

    struct MemoBudget(AtomicUsize);

    impl VixReadOperation for MemoBudget {
        fn is_cancelled(&self) -> bool {
            false
        }
        fn try_check_memory(&self, bytes: usize) -> Result<bool> {
            Ok(bytes <= self.0.load(Ordering::SeqCst))
        }
    }

    #[test]
    fn bounded_memo_budget_refusal_is_optional_and_releases_reservations() {
        let memory = Arc::new(crate::reader::ReaderMemory::new());
        let baseline = memo_accounted(&memory);
        let operation = Arc::new(MemoBudget(AtomicUsize::new(0)));
        with_read_operation(operation.clone(), || {
            assert!(
                PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(memo_accounted(&memory), baseline);
            operation.0.store(usize::MAX, Ordering::SeqCst);
            let windows = PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
                .unwrap()
                .unwrap();
            let metadata = memo_accounted(&memory);
            operation.0.store(metadata, Ordering::SeqCst);
            let source = Arc::new(MemoSource {
                reads: parking_lot::Mutex::new(Vec::new()),
                value: 7,
            });
            let blob = RangedBlob::new(source.clone(), 0..1024);
            {
                let _scope = blob.prefetch_scope(windows.clone());
                memo_read(&blob, 0);
                memo_read(&blob, 0);
            }
            assert_eq!(source.reads.lock().len(), 2);
            assert!(windows.covering(&(0..32)).is_none());
            assert_eq!(memo_accounted(&memory), metadata);
            assert_eq!(windows.memo.as_ref().unwrap().state.lock().entries, 0);
            drop(windows);
            assert_eq!(memo_accounted(&memory), baseline);
        });
    }

    #[test]
    fn bounded_memo_admission_errors_and_panics_roll_back_entries_and_memory() {
        struct Admission {
            mode: u8,
            cancelled: std::sync::atomic::AtomicBool,
        }
        impl VixReadOperation for Admission {
            fn is_cancelled(&self) -> bool {
                self.cancelled.load(Ordering::SeqCst)
            }
            fn try_check_memory(&self, _: usize) -> Result<bool> {
                match self.mode {
                    0 => Ok(false),
                    1 => Err(VixError::Malformed("injected admission error".into())),
                    2 => {
                        self.cancelled.store(true, Ordering::SeqCst);
                        Ok(true)
                    }
                    _ => panic!("injected admission panic"),
                }
            }
        }
        let memory = Arc::new(crate::reader::ReaderMemory::new());
        let baseline = memo_accounted(&memory);
        for mode in 0..4 {
            let operation = Arc::new(Admission {
                mode,
                cancelled: std::sync::atomic::AtomicBool::new(false),
            });
            let created = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                with_read_operation(operation.clone(), || {
                    PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
                })
            }));
            match mode {
                0 => assert!(created.unwrap().unwrap().is_none()),
                1 => assert!(matches!(created.unwrap(), Err(VixError::Malformed(_)))),
                2 => assert!(matches!(created.unwrap(), Err(VixError::Cancelled))),
                _ => assert!(created.is_err()),
            }
            assert_eq!(memo_accounted(&memory), baseline);
            operation.cancelled.store(false, Ordering::SeqCst);
            let windows = PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
                .unwrap()
                .unwrap();
            let metadata_total = memo_accounted(&memory);
            let recorded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                windows.add_with_operation(
                    0..32,
                    Bytes::from_static(&[7; 32]),
                    Some(operation.as_ref()),
                )
            }));
            match mode {
                0 => assert!(recorded.unwrap().is_ok()),
                1 => assert!(matches!(recorded.unwrap(), Err(VixError::Malformed(_)))),
                2 => assert!(matches!(recorded.unwrap(), Err(VixError::Cancelled))),
                _ => assert!(recorded.is_err()),
            }
            assert_eq!(memo_accounted(&memory), metadata_total);
            {
                let state = windows.memo.as_ref().unwrap().state.lock();
                assert_eq!(state.entries, 0);
                assert!(state.windows.is_empty());
                assert_eq!(state.bytes, metadata_total - baseline);
            }
            windows.add(0..32, Bytes::from_static(&[7; 32])).unwrap();
            assert_eq!(windows.covering(&(0..32)).unwrap().as_ref(), &[7; 32]);
            drop(windows);
            assert_eq!(memo_accounted(&memory), baseline);
        }
    }

    #[test]
    fn bounded_memo_compact_copy_and_slice_keep_their_memory_owner() {
        let memory = Arc::new(crate::reader::ReaderMemory::new());
        let baseline = memo_accounted(&memory);
        let windows = PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
            .unwrap()
            .unwrap();
        let source = Bytes::from(vec![9; 1024 * 1024]);
        let original = source.slice(123..155);
        windows.add(0..32, original.clone()).unwrap();
        let hit = windows.covering(&(8..16)).unwrap();
        assert_eq!(hit.as_ref(), &[9; 8]);
        assert_ne!(hit.as_ptr(), original.slice(8..16).as_ptr());
        drop(windows);
        assert_eq!(
            memo_accounted(&memory),
            baseline + 32 + BoundedReadMemo::PAYLOAD_OVERHEAD
        );
        drop(hit);
        assert_eq!(memo_accounted(&memory), baseline);
    }

    #[test]
    fn bounded_memo_error_and_unwind_drop_scope_without_cross_evaluation_reuse() {
        let memory = Arc::new(crate::reader::ReaderMemory::new());
        let baseline = memo_accounted(&memory);
        let source = Arc::new(MemoSource {
            reads: parking_lot::Mutex::new(Vec::new()),
            value: 7,
        });
        let blob = RangedBlob::new(source.clone(), 0..1024);
        for panic in [false, true] {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let windows = PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
                    .unwrap()
                    .unwrap();
                let _scope = blob.prefetch_scope(windows);
                memo_read(&blob, 0);
                memo_read(&blob, 0);
                assert!(!panic, "injected visitor panic");
                Err::<(), _>(anyhow::anyhow!("injected visitor error"))
            }));
            if panic {
                assert!(outcome.is_err());
            } else {
                assert!(outcome.unwrap().is_err());
            }
            assert_eq!(memo_accounted(&memory), baseline);
            source.reads.lock().clear();
            memo_read(&blob, 0);
            memo_read(&blob, 0);
            assert_eq!(source.reads.lock().len(), 2);
        }
    }

    #[test]
    fn bounded_memo_failed_and_dropped_io_release_all_owners() {
        struct FaultSource(bool);
        impl VixRangeSource for FaultSource {
            fn len(&self) -> u64 {
                1024
            }
            fn fetch(&self, _range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
                if self.0 {
                    futures::future::pending().boxed()
                } else {
                    futures::future::ready(Err(anyhow::anyhow!("injected IO error"))).boxed()
                }
            }
        }

        for pending in [false, true] {
            let memory = Arc::new(crate::reader::ReaderMemory::new());
            let baseline = memo_accounted(&memory);
            let blob = RangedBlob::new(Arc::new(FaultSource(pending)), 0..1024);
            let windows = PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
                .unwrap()
                .unwrap();
            let scope = blob.prefetch_scope(windows);
            let mut read = blob.read_at().read_at(0, 32, Alignment::none());
            if pending {
                assert!(read.as_mut().now_or_never().is_none());
            } else {
                assert!(read.as_mut().now_or_never().unwrap().is_err());
            }
            drop(scope);
            if pending {
                assert!(memo_accounted(&memory) > baseline);
            }
            drop(read);
            assert_eq!(memo_accounted(&memory), baseline);
        }
    }

    #[test]
    fn bounded_memo_cancelled_hits_do_not_read_or_leak() {
        struct Cancelled(std::sync::atomic::AtomicBool);
        impl VixReadOperation for Cancelled {
            fn is_cancelled(&self) -> bool {
                self.0.load(Ordering::SeqCst)
            }
            fn try_check_memory(&self, _bytes: usize) -> Result<bool> {
                Ok(!self.is_cancelled())
            }
        }

        let memory = Arc::new(crate::reader::ReaderMemory::new());
        let baseline = memo_accounted(&memory);
        let source = Arc::new(MemoSource {
            reads: parking_lot::Mutex::new(Vec::new()),
            value: 7,
        });
        let blob = RangedBlob::new(source.clone(), 0..1024);
        let operation = Arc::new(Cancelled(std::sync::atomic::AtomicBool::new(false)));
        with_read_operation(operation.clone(), || {
            let windows = PrefetchedWindows::bounded_recording(memory.clone(), 4096, 8)
                .unwrap()
                .unwrap();
            let _scope = blob.prefetch_scope(windows);
            memo_read(&blob, 0);
            operation.0.store(true, Ordering::SeqCst);
            assert!(
                futures::executor::block_on(blob.read_at().read_at(0, 32, Alignment::none()))
                    .is_err()
            );
            assert_eq!(source.reads.lock().len(), 1);
        });
        assert_eq!(memo_accounted(&memory), baseline);
    }

    #[test]
    fn bounded_memo_concurrent_recording_stays_within_both_limits() {
        let memory = Arc::new(crate::reader::ReaderMemory::new());
        let baseline = memo_accounted(&memory);
        let windows = PrefetchedWindows::bounded_recording(memory.clone(), 4096, 4)
            .unwrap()
            .unwrap();
        std::thread::scope(|threads| {
            for i in 0..16u8 {
                let windows = &windows;
                threads.spawn(move || {
                    let offset = u64::from(i) * 32;
                    windows
                        .add(offset..offset + 32, Bytes::from(vec![i; 32]))
                        .unwrap();
                });
            }
        });
        {
            let state = windows.memo.as_ref().unwrap().state.lock();
            assert_eq!(state.entries, 4);
            assert_eq!(state.windows.len(), 4);
            assert!(state.bytes <= 4096);
            for (range, bytes) in &state.windows {
                assert_eq!(bytes.as_ref(), &[(range.start / 32) as u8; 32]);
            }
        }
        drop(windows);
        assert_eq!(memo_accounted(&memory), baseline);
    }

    struct IoBudget {
        live: Arc<AtomicUsize>,
        calls: AtomicUsize,
        cancelled: AtomicBool,
        limit: usize,
    }

    struct IoCharge(Arc<AtomicUsize>, usize);
    impl Drop for IoCharge {
        fn drop(&mut self) {
            self.0.fetch_sub(self.1, Ordering::SeqCst);
        }
    }
    impl VixReadOperation for IoBudget {
        fn is_cancelled(&self) -> bool {
            self.cancelled.load(Ordering::SeqCst)
        }
        fn reserve_io(&self, bytes: usize) -> Result<Option<Arc<dyn Send + Sync>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let previous = self.live.fetch_add(bytes, Ordering::SeqCst);
            if previous + bytes > self.limit {
                self.live.fetch_sub(bytes, Ordering::SeqCst);
                return Err(VixError::Callback(anyhow::anyhow!(
                    "Resources exhausted: test IO needs {bytes} bytes"
                )));
            }
            Ok(Some(Arc::new(IoCharge(self.live.clone(), bytes))))
        }
    }
    fn io_budget(limit: usize) -> Arc<IoBudget> {
        Arc::new(IoBudget {
            live: Arc::new(AtomicUsize::new(0)),
            calls: AtomicUsize::new(0),
            cancelled: AtomicBool::new(false),
            limit,
        })
    }
    struct FreshSource;
    impl VixRangeSource for FreshSource {
        fn len(&self) -> u64 {
            128
        }
        fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            // Deliberately unaligned to exercise the alignment-copy owner.
            let data = Bytes::from(vec![7; (range.end - range.start) as usize + 1]).slice(1..);
            futures::future::ready(Ok(data)).boxed()
        }
    }

    /// Records what the operation had admitted when the backend was asked.
    struct AdmissionProbe {
        live: Arc<AtomicUsize>,
        fetches: AtomicUsize,
        admitted_at_fetch: AtomicUsize,
    }
    impl VixRangeSource for AdmissionProbe {
        fn len(&self) -> u64 {
            128
        }
        fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            self.admitted_at_fetch
                .store(self.live.load(Ordering::SeqCst), Ordering::SeqCst);
            let data = Bytes::from(vec![7; (range.end - range.start) as usize]);
            futures::future::ready(Ok(data)).boxed()
        }
    }

    #[test]
    fn io_payload_is_admitted_before_the_backend_allocates_it() {
        for limit in [1024, 0] {
            let op = io_budget(limit);
            let probe = Arc::new(AdmissionProbe {
                live: op.live.clone(),
                fetches: AtomicUsize::new(0),
                admitted_at_fetch: AtomicUsize::new(0),
            });
            let blob = RangedBlob::new(probe.clone(), 0..128);
            let read = with_read_operation(op.clone(), || blob.read_at());
            let result = futures::executor::block_on(read.read_at(0, 64, Alignment::of::<u64>()));
            if limit > 0 {
                let bytes = result.unwrap().unwrap_host();
                assert_eq!(probe.fetches.load(Ordering::SeqCst), 1);
                assert_eq!(
                    probe.admitted_at_fetch.load(Ordering::SeqCst),
                    64,
                    "an in-flight read is already charged"
                );
                drop(bytes);
            } else {
                let text = result.unwrap_err().to_string();
                assert!(text.contains("Resources exhausted"), "{text}");
                assert_eq!(
                    probe.fetches.load(Ordering::SeqCst),
                    0,
                    "a refused read never reaches the backend"
                );
            }
            drop(read);
            drop(blob);
            assert_eq!(op.live.load(Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn io_charge_follows_buffers_not_bridge_or_operation() {
        let op = io_budget(1024);
        let blob = RangedBlob::new(Arc::new(FreshSource), 0..128);
        let read = with_read_operation(op.clone(), || blob.read_at());
        let bytes = futures::executor::block_on(read.read_at(0, 64, Alignment::of::<u64>()))
            .unwrap()
            .unwrap_host();
        assert_eq!(bytes.as_ref(), &[7; 64]);
        assert_eq!(op.live.load(Ordering::SeqCst), 64);
        assert_eq!(
            op.calls.load(Ordering::SeqCst),
            2,
            "the alignment copy needs a new owner"
        );
        // ByteBuffer slices must start on the buffer alignment (8 bytes here).
        let slice = bytes.slice(8..16);
        drop(bytes);
        drop(read);
        drop(blob);
        assert_eq!(op.live.load(Ordering::SeqCst), 64);
        drop(slice);
        assert_eq!(op.live.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn io_admission_and_cancel_errors_release_payloads() {
        for (limit, cancel) in [(0, false), (80, false), (1024, true)] {
            let op = io_budget(limit);
            let blob = RangedBlob::new(Arc::new(FreshSource), 0..128);
            let read = with_read_operation(op.clone(), || blob.read_at());
            op.cancelled.store(cancel, Ordering::SeqCst);
            let error = futures::executor::block_on(read.read_at(0, 64, Alignment::of::<u64>()))
                .unwrap_err();
            let text = error.to_string();
            assert!(
                text.contains(if cancel {
                    "cancelled"
                } else {
                    "Resources exhausted"
                }),
                "{text}"
            );
            drop(read);
            assert_eq!(op.live.load(Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn recording_window_copy_replaces_charge_and_footer_never_retains_it() {
        let op = io_budget(1024);
        let blob = RangedBlob::new(Arc::new(FreshSource), 0..128);
        let windows = PrefetchedWindows::recording();
        with_read_operation(op.clone(), || {
            let _scope = blob.prefetch_scope(windows.clone());
            let read = blob.read_at();
            for offset in [0, 32] {
                drop(
                    futures::executor::block_on(read.read_at(offset, 32, Alignment::none()))
                        .unwrap(),
                );
            }
            assert_eq!(op.live.load(Ordering::SeqCst), 64);
            let calls = op.calls.load(Ordering::SeqCst);
            drop(futures::executor::block_on(read.read_at(0, 64, Alignment::none())).unwrap());
            assert_eq!(
                op.calls.load(Ordering::SeqCst),
                calls,
                "covered windows are not charged again"
            );
            // An opening may see a charged recording window. Footer compaction
            // must detach it before publishing shared reader state.
            let (read, opening) = blob.opening_read_at();
            drop(futures::executor::block_on(read.read_at(0, 64, Alignment::none())).unwrap());
            drop(opening.finish());
        });
        drop(windows);
        assert_eq!(op.live.load(Ordering::SeqCst), 0);
        let read = with_read_operation(op.clone(), || blob.read_at());
        let calls = op.calls.load(Ordering::SeqCst);
        drop(futures::executor::block_on(read.read_at(0, 64, Alignment::none())).unwrap());
        assert_eq!(op.calls.load(Ordering::SeqCst), calls);
        assert_eq!(op.live.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn opening_and_resident_payloads_do_not_receive_io_charges() {
        let op = io_budget(0);
        with_read_operation(op.clone(), || {
            let blob = RangedBlob::new(Arc::new(FreshSource), 0..128);
            let (read, opening) = blob.opening_read_at();
            drop(futures::executor::block_on(read.read_at(0, 64, Alignment::none())).unwrap());
            drop(opening.finish());
            let blob = RangedBlob::new(
                BytesRangeSource::new("resident", Bytes::from(vec![7; 128])),
                0..128,
            );
            drop(
                futures::executor::block_on(blob.read_at().read_at(0, 64, Alignment::none()))
                    .unwrap(),
            );
        });
        assert_eq!(op.calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn compact_footer_trim_translates_blob_relative_offsets() {
        use arrow::{
            array::Int64Array,
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        let schema = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(Int64Array::from_iter_values(0..131072))],
        )
        .unwrap();
        let blob = crate::container::write_vortex_blob(
            &schema,
            &[batch],
            crate::container::addressable_strategy(),
            1,
        )
        .unwrap();
        assert!(blob.len() > VORTEX_FOOTER_INITIAL_READ_BYTES as usize);
        let base = 16 * 1024 * 1024u64;
        let end = base + blob.len() as u64;
        let length = VORTEX_FOOTER_INITIAL_READ_BYTES as usize;
        let ranges = vec![(
            end - length as u64..end,
            Bytes::copy_from_slice(&blob[blob.len() - length..]),
        )];
        let old = OpeningMemory::trim_to_consumed_suffix(&ranges, 0, end).unwrap();
        let fixed = OpeningMemory::trim_to_consumed_suffix(&ranges, base, end).unwrap();
        assert_eq!(
            old[0].1.len(),
            length,
            "comparing blob-relative offsets with absolute ranges keeps the whole window"
        );
        assert!(
            fixed[0].1.len() < old[0].1.len(),
            "translating the blob base must trim the retained window"
        );
        assert_eq!(fixed[0].1.as_ref(), &blob[blob.len() - fixed[0].1.len()..]);
        assert!(fixed[0].1.len() >= VORTEX_FOOTER_READ_BYTES as usize);

        // Also exercise finish's caller translation, not only the helper.
        let mut object = vec![0; base as usize];
        object.extend_from_slice(&blob);
        let ranged = RangedBlob::new(
            BytesRangeSource::new("footer-base-test", Bytes::from(object)),
            base..end,
        );
        let (_, opening) = ranged.opening_read_at();
        opening.retain(ranges[0].0.clone(), ranges[0].1.clone());
        drop(opening.finish());
        let retained = ranged.footer.ranges.get().unwrap();
        let expected = &fixed[0];
        assert_eq!(retained[0].0, expected.0);
        assert_eq!(
            retained[0]
                .1
                .decode(&Arc::new(crate::reader::ReaderMemory::new()), None)
                .unwrap(),
            expected.1
        );

        // Zero-base remains identical; nonzero-base changes coordinates, not content.
        let zero_end = blob.len() as u64;
        let zero_ranges = vec![(zero_end - length as u64..zero_end, ranges[0].1.clone())];
        let zero = OpeningMemory::trim_to_consumed_suffix(&zero_ranges, 0, zero_end).unwrap();
        assert_eq!(zero[0].1, fixed[0].1);
        assert_eq!(zero[0].0.start + base, fixed[0].0.start);
        assert!(OpeningMemory::trim_to_consumed_suffix(&ranges, end + 1, end).is_none());
    }

    #[test]
    fn compact_footer_roundtrip_and_smaller_retention() {
        let raw = Bytes::from((0..262144).map(|i| (i % 13) as u8).collect::<Vec<_>>());
        let original = FooterBytes::with_compression(raw.clone(), false);
        let compressed = FooterBytes::with_compression(raw.clone(), true);
        assert!(
            compressed.decoded_len.is_some(),
            "compression must actually be exercised"
        );
        assert!(compressed.len() < original.len() / 2);
        let memory = Arc::new(crate::reader::ReaderMemory::new());
        let decoded = compressed.decode(&memory, None).unwrap();
        assert_eq!(decoded, raw);
        assert_eq!(&decoded[17..190003], &raw[17..190003]);
        drop(decoded);
        let plain = original.decode(&memory, None).unwrap();
        assert_eq!(plain, raw);
    }

    #[test]
    fn compact_footer_admission_cancel_and_corruption() {
        let memory = Arc::new(crate::reader::ReaderMemory::new());
        let compressed = FooterBytes::with_compression(Bytes::from(vec![3; 65536]), true);
        let op = io_budget(1024);
        op.cancelled.store(true, Ordering::SeqCst);
        assert!(
            compressed
                .decode(&memory, Some(op.as_ref()))
                .unwrap_err()
                .to_string()
                .contains("cancelled")
        );
        struct Deny;
        impl VixReadOperation for Deny {
            fn is_cancelled(&self) -> bool {
                false
            }
            fn check_memory(&self, _: usize) -> Result<()> {
                Err(VixError::Malformed("compact-budget-denied".into()))
            }
        }
        assert!(
            compressed
                .decode(&memory, Some(&Deny))
                .unwrap_err()
                .to_string()
                .contains("compact-budget-denied")
        );
        let corrupt = FooterBytes {
            bytes: Bytes::from_static(b"broken zstd"),
            decoded_len: Some(1024),
        };
        assert!(corrupt.decode(&memory, None).is_err());
    }

    #[test]
    fn encoded_footer_ranges_fetch_only_missing_overlap_windows() {
        struct RecordingSource {
            reads: parking_lot::Mutex<Vec<Range<u64>>>,
        }
        impl VixRangeSource for RecordingSource {
            fn len(&self) -> u64 {
                10
            }
            fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
                self.reads.lock().push(range.clone());
                futures::future::ready(Ok(Bytes::from_static(b"0123456789")
                    .slice(range.start as usize..range.end as usize)))
                .boxed()
            }
        }
        let source = Arc::new(RecordingSource {
            reads: parking_lot::Mutex::new(Vec::new()),
        });
        let blob = RangedBlob::new(source.clone(), 0..10);
        let (read, opening) = blob.opening_read_at();
        for offset in [2, 6] {
            futures::executor::block_on(read.read_at(offset, 2, Alignment::none())).unwrap();
        }
        drop(opening.finish());
        source.reads.lock().clear();
        let read = blob.read_at();
        let bytes = futures::executor::block_on(read.read_at(0, 10, Alignment::none()))
            .unwrap()
            .unwrap_host();
        assert_eq!(bytes.as_ref(), b"0123456789");
        assert_eq!(*source.reads.lock(), vec![0..2, 4..6, 8..10]);
        source.reads.lock().clear();
        let bytes = futures::executor::block_on(read.read_at(2, 2, Alignment::none()))
            .unwrap()
            .unwrap_host();
        assert_eq!(bytes.as_ref(), b"23");
        assert!(source.reads.lock().is_empty());
    }

    struct Operation(AtomicBool);

    impl VixReadOperation for Operation {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }

    #[test]
    fn range_errors_preserve_original_marker_through_reader_and_vortex_bridges() {
        #[derive(Debug, thiserror::Error)]
        #[error("range denied by resource budget")]
        struct Denied;

        struct DeniedSource;
        impl VixRangeSource for DeniedSource {
            fn len(&self) -> u64 {
                4
            }

            fn fetch(&self, _: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
                futures::future::ready(Err(anyhow::Error::new(Denied))).boxed()
            }
        }

        let error = anyhow::Error::new(block_fetch(&DeniedSource, 0..4).unwrap_err());
        assert!(error.chain().any(|cause| cause.is::<Denied>()));
        let error = anyhow::Error::new(block_fetch_many(&DeniedSource, vec![0..4]).unwrap_err());
        assert!(error.chain().any(|cause| cause.is::<Denied>()));
        let error =
            anyhow::Error::new(block_fetch_separate(&DeniedSource, vec![0..1, 3..4]).unwrap_err());
        assert!(error.chain().any(|cause| cause.is::<Denied>()));

        let blob = RangedBlob::new(Arc::new(DeniedSource), 0..4);
        let error = futures::executor::block_on(blob.read_at().read_at(0, 4, Alignment::none()))
            .unwrap_err();
        let error = anyhow::Error::new(VixError::Vortex(error));
        assert!(error.chain().any(|cause| cause.is::<Denied>()));
    }

    #[test]
    fn read_operation_restores_nested_and_unwound_scopes() {
        let active = Arc::new(Operation(AtomicBool::new(false)));
        let cancelled = Arc::new(Operation(AtomicBool::new(true)));
        with_read_operation(active, || {
            assert!(check_read_cancelled().is_ok());
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                with_read_operation(cancelled, || {
                    assert!(matches!(check_read_cancelled(), Err(VixError::Cancelled)));
                    panic!("unwind the inner operation");
                });
            }));
            assert!(result.is_err());
            assert!(check_read_cancelled().is_ok());
        });
        assert!(check_read_cancelled().is_ok());
    }

    #[test]
    fn ephemeral_io_carries_cancellation_without_poisoning_shared_blob() {
        let source = BytesRangeSource::new("shared", Bytes::from_static(b"abcd"));
        let blob = RangedBlob::new(source, 0..4);
        let operation = Arc::new(Operation(AtomicBool::new(false)));
        let read_at = with_read_operation(operation.clone(), || blob.read_at());
        let pending = read_at.read_at(0, 4, Alignment::none());
        operation.0.store(true, Ordering::Release);
        let error = futures::executor::block_on(pending).unwrap_err();
        let error = anyhow::Error::new(error);
        assert!(error.chain().any(|cause| {
            matches!(cause.downcast_ref::<VixError>(), Some(VixError::Cancelled))
        }));
        let fresh = blob.read_at();
        let bytes = futures::executor::block_on(fresh.read_at(0, 4, Alignment::none()))
            .unwrap()
            .unwrap_host();
        assert_eq!(bytes.as_ref(), b"abcd");
    }

    #[test]
    fn compact_retained_window_releases_the_parent_owner() {
        struct Owner {
            bytes: Vec<u8>,
            dropped: Arc<AtomicBool>,
        }
        impl AsRef<[u8]> for Owner {
            fn as_ref(&self) -> &[u8] {
                &self.bytes
            }
        }
        impl Drop for Owner {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::Release);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let original = Bytes::from_owner(Owner {
            bytes: vec![7; 1024 * 1024],
            dropped: Arc::clone(&dropped),
        });
        let retained = compact_bytes(original.slice(4096..4100));
        drop(original);
        assert!(dropped.load(Ordering::Acquire));
        assert_eq!(retained.as_ref(), &[7, 7, 7, 7]);
    }
}
