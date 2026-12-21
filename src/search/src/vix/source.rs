// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <http://www.gnu.org/licenses/>.

//! Executor-agnostic range sources. Cached sources contain only immutable
//! object identity; ephemeral reads capture the calling operation before Vortex
//! hands them to its IO executor. Admission wait and active IO timeout are separate.

use std::{
    cell::RefCell,
    ops::Range,
    sync::{
        Arc, LazyLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};
use futures::{FutureExt, StreamExt, TryStreamExt, future::BoxFuture};
use infra::cache::storage::{RangeRead, RangeSource};
use object_store::{ObjectStore, path::Path};
use parking_lot::Mutex;
use tokio::{
    runtime::Handle,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, watch},
};
use vortex_index::VixRangeSource;

#[cfg(test)]
#[path = "residual_route_tests.rs"]
mod residual_route_tests;

#[cfg(test)]
mod warmup_tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VixReadMode {
    Cached,
    Ranged,
}

/// The last route attempted for one file; retries overwrite it, not count twice.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) enum FileRoute {
    #[default]
    Fallback,
    Postings,
    NativeDocs,
    ResultCache,
    Metadata,
}

pub fn vix_read_mode() -> VixReadMode {
    match config::get_config().common.vix_read_mode.as_str() {
        "cached" => VixReadMode::Cached,
        _ => VixReadMode::Ranged,
    }
}

/// Logical counters count successfully returned ranges, including cache hits.
/// Physical counters count completed coalesced reads (including gap bytes), not
/// HTTP attempts/retries. Unknown ObjectStore implementations are never called remote.
#[derive(Debug, Default)]
pub struct FetchStats {
    pub(super) route: Mutex<FileRoute>,
    pub fetches: AtomicU64,
    pub bytes: AtomicU64,
    pub batches: AtomicU64,
    pub physical_fetches: AtomicU64,
    pub physical_bytes: AtomicU64,
    pub memory_fetches: AtomicU64,
    pub memory_bytes: AtomicU64,
    pub disk_fetches: AtomicU64,
    pub disk_bytes: AtomicU64,
    /// Ranges every block of which the disk block tier held.
    pub block_fetches: AtomicU64,
    pub block_bytes: AtomicU64,
    pub remote_fetches: AtomicU64,
    pub remote_bytes: AtomicU64,
    /// Bytes actually moved from object storage: `remote_bytes` plus the
    /// block-alignment over-fetch of block-tier fills.
    pub remote_physical_bytes: AtomicU64,
    pub object_store_fetches: AtomicU64,
    pub object_store_bytes: AtomicU64,
    pub queue_micros: AtomicU64,
    /// Time inside byte admission, including waits dropped on cancellation.
    pub byte_queue_micros: AtomicU64,
    /// Time inside enabled count admission, including cancelled waits.
    pub count_queue_micros: AtomicU64,
    pub active_micros: AtomicU64,
    pub evaluation_queue_micros: AtomicU64,
    source_metrics: Option<FetchSourceMetrics>,
}

#[derive(Debug)]
struct FetchSourceMetrics {
    counters: [Count; 4],
    published: Mutex<[usize; 4]>,
}

impl FetchStats {
    pub(crate) fn for_source(
        metrics: ExecutionPlanMetricsSet,
        partition: usize,
        location: String,
    ) -> Self {
        let mut stats = Self::default();
        stats.source_metrics = Some(FetchSourceMetrics {
            counters: [
                "vix_fetch_byte_admission_wait_ns",
                "vix_fetch_count_admission_wait_ns",
                "vix_fetch_queue_wall_ns",
                "vix_fetch_active_wall_ns",
            ]
            .map(|name| {
                MetricBuilder::new(&metrics)
                    .with_new_label("file", location.clone())
                    .counter(name, partition)
            }),
            published: Mutex::new([0; 4]),
        });
        stats
    }

    fn publish_source_metrics(&self) {
        let Some(source) = &self.source_metrics else {
            return;
        };
        // Serialize snapshots and publish monotonic deltas: concurrent read
        // completions must neither double count nor overwrite newer totals.
        // Registering counters at construction and updating on events makes
        // completed waits visible before an early-LIMIT metrics snapshot.
        let mut published = source.published.lock();
        for ((counter, prior), micros) in source.counters.iter().zip(published.iter_mut()).zip([
            &self.byte_queue_micros,
            &self.count_queue_micros,
            &self.queue_micros,
            &self.active_micros,
        ]) {
            let nanos = micros.load(Ordering::Relaxed).saturating_mul(1000);
            let current = nanos.min(usize::MAX as u64) as usize;
            let delta = current.saturating_sub(*prior);
            if delta != 0 {
                counter.add(delta);
                *prior = current;
            }
        }
    }
}

impl Drop for FetchStats {
    fn drop(&mut self) {
        // ActiveFetch records its timer before releasing its stats owner.
        self.publish_source_metrics();
    }
}

thread_local! {
    static OPERATION: RefCell<Option<Arc<ReadOperation>>> = const { RefCell::new(None) };
}

pub(crate) struct ReadOperation {
    stats: Arc<FetchStats>,
    rollup: Option<Arc<FetchStats>>,
    stopped: watch::Sender<bool>,
    deadline: Option<Instant>,
    evaluation: Option<Weak<EvaluationMemory>>,
}

impl ReadOperation {
    pub(super) fn set_route(&self, route: FileRoute) {
        *self.stats.route.lock() = route;
    }

    pub(crate) fn new(stats: Arc<FetchStats>, deadline: Option<Instant>) -> Arc<Self> {
        let (stopped, _) = watch::channel(false);
        Arc::new(Self {
            stats,
            rollup: None,
            stopped,
            deadline,
            evaluation: None,
        })
    }

    /// A completed file's cost can be sampled independently of unfinished
    /// lookahead, while every read still contributes once to query totals.
    pub(super) fn for_file(self: &Arc<Self>, stats: Arc<FetchStats>) -> Arc<Self> {
        let root = self.rollup.as_ref().unwrap_or(&self.stats);
        Arc::new(Self {
            rollup: (!Arc::ptr_eq(root, &stats)).then(|| Arc::clone(root)),
            stats,
            stopped: self.stopped.clone(),
            deadline: self.deadline,
            evaluation: None,
        })
    }

    fn record(&self, update: impl Fn(&FetchStats)) {
        update(&self.stats);
        self.stats.publish_source_metrics();
        if let Some(rollup) = &self.rollup {
            update(rollup);
            rollup.publish_source_metrics();
        }
    }

    pub(crate) fn owner_guard(self: &Arc<Self>) -> ReadOperationGuard {
        ReadOperationGuard(Arc::clone(self))
    }

    pub(crate) fn run<T>(self: &Arc<Self>, work: impl FnOnce() -> T) -> T {
        struct Restore(Option<Arc<ReadOperation>>);
        impl Drop for Restore {
            fn drop(&mut self) {
                OPERATION.with(|slot| *slot.borrow_mut() = self.0.take());
            }
        }
        let _restore = Restore(OPERATION.with(|slot| slot.replace(Some(Arc::clone(self)))));
        vortex_index::with_read_operation(
            Arc::clone(self) as Arc<dyn vortex_index::VixReadOperation>,
            work,
        )
    }

    fn for_evaluation(self: &Arc<Self>, permit: &EvaluationPermit) -> Arc<Self> {
        Arc::new(Self {
            stats: Arc::clone(&self.stats),
            rollup: self.rollup.clone(),
            stopped: self.stopped.clone(),
            deadline: self.deadline,
            evaluation: Some(Arc::downgrade(&permit.memory)),
        })
    }

    pub(super) fn run_evaluation<T>(
        self: &Arc<Self>,
        permit: &EvaluationPermit,
        work: impl FnOnce() -> T,
    ) -> T {
        self.for_evaluation(permit).run(work)
    }

    pub(super) fn cancel(&self) {
        self.stopped.send_replace(true);
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        *self.stopped.borrow()
            || self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
    }

    pub(super) async fn cancelled(&self) {
        let mut stopped = self.stopped.subscribe();
        let signal = async {
            loop {
                if *stopped.borrow_and_update() {
                    return;
                }
                if stopped.changed().await.is_err() {
                    return;
                }
            }
        };
        match self.deadline {
            Some(deadline) => tokio::select! {
                _ = signal => {},
                _ = tokio::time::sleep_until(deadline.into()) => {},
            },
            None => signal.await,
        }
    }
}

impl vortex_index::VixReadOperation for ReadOperation {
    fn is_cancelled(&self) -> bool {
        self.is_cancelled()
    }
    fn try_check_memory(&self, owned_bytes: usize) -> vortex_index::Result<bool> {
        if self.is_cancelled() {
            return Err(vortex_index::VixError::Cancelled);
        }
        let result = match self.evaluation.as_ref().and_then(Weak::upgrade) {
            Some(memory) => memory
                .try_check(owned_bytes)
                .map_err(vortex_index::VixError::Callback),
            None => Ok(false),
        };
        if self.is_cancelled() {
            return Err(vortex_index::VixError::Cancelled);
        }
        result
    }
    fn check_memory(&self, owned_bytes: usize) -> vortex_index::Result<()> {
        if self.is_cancelled() {
            return Err(vortex_index::VixError::Cancelled);
        }
        if let Some(memory) = self.evaluation.as_ref().and_then(Weak::upgrade) {
            memory
                .check(owned_bytes, &|| self.is_cancelled())
                .map_err(vortex_index::VixError::Callback)?;
        }
        Ok(())
    }
    fn acquire_decode_permit(&self) -> vortex_index::Result<Option<Box<dyn Send + Sync>>> {
        let permit = DECODE_GATE.acquire(&|| self.is_cancelled())?;
        Ok(Some(Box::new(permit)))
    }
}

pub(crate) struct ReadOperationGuard(Arc<ReadOperation>);
impl Drop for ReadOperationGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn current_operation() -> Option<Arc<ReadOperation>> {
    OPERATION.with(|slot| slot.borrow().clone())
}

fn cancelled_error() -> anyhow::Error {
    vortex_index::VixError::Cancelled.into()
}

async fn cancelled(operation: Option<&Arc<ReadOperation>>) {
    match operation {
        Some(operation) => operation.cancelled().await,
        None => futures::future::pending().await,
    }
}

/// A fetch batch larger than its gate. A static property of the file layout
/// and the requested ranges, never of contention: the file takes the scan
/// branch (`budget_refused`).
#[derive(Clone, Copy, Debug)]
pub(super) struct FetchBudgetExceeded {
    requested: usize,
    budget: usize,
}
impl std::fmt::Display for FetchBudgetExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "VIX fetch batch of {} bytes exceeds the {} byte gate (ZO_VIX_FETCH_MAX_BYTES)",
            self.requested, self.budget
        )
    }
}
impl std::error::Error for FetchBudgetExceeded {}

/// The evaluation memory pool stayed full for the whole grace period while a
/// reader needed to grow. The pool is a hard ceiling on the measured memory
/// of evaluations in flight, so the evaluation stops and its file takes the
/// scan branch (`pool_exhausted`); the refusal is sticky for the permit.
/// Normal operation never gets here: it means `ZO_VIX_SEARCH_CONCURRENCY` ×
/// the per-evaluation peak exceeds `ZO_VIX_EVAL_MAX_BYTES` (or an accounting
/// regression inflated the charges).
#[derive(Clone, Copy, Debug)]
pub(super) struct EvaluationMemoryExhausted {
    requested: usize,
    limit: usize,
}
impl std::fmt::Display for EvaluationMemoryExhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "VIX evaluation needs {} bytes but the {} byte evaluation memory pool \
             (ZO_VIX_EVAL_MAX_BYTES) stayed full for {GROWTH_WAIT:?}",
            self.requested, self.limit
        )
    }
}
impl std::error::Error for EvaluationMemoryExhausted {}

/// Exact-byte reservations, without rounding or the u32 limit of acquire_many.
/// Admission may fill the gate to the byte. With room and nobody queued it is
/// one check under the occupancy lock; once an acquirer has to wait, later
/// arrivals queue behind it FIFO until the queue drains. Taking the FIFO
/// mutex for every admission made admission a lock convoy on busy workers -
/// each handoff waits for the woken task to be scheduled, so with ample room
/// 600 admitters saw a 0.96 ms mean admission wait beside 5 ms CPU slices
/// (0.00 ms with this fast path). A lease grows after admission by waiting
/// for releases ([`BytePermit::resize`]).
struct ByteGate {
    limit: usize,
    state: Mutex<Occupancy>,
    changed: Notify,
    /// Wakes synchronous growth waiters on release.
    released: parking_lot::Condvar,
    released_lock: parking_lot::Mutex<()>,
    /// The FIFO: its holder is the head of the queue, awaiting `changed`.
    waiters: tokio::sync::Mutex<()>,
    /// Publish occupancy as `vix_eval_memory_bytes`, the number that sizes
    /// `ZO_VIX_EVAL_MAX_BYTES`.
    published: bool,
}
#[derive(Default)]
struct Occupancy {
    used: usize,
    /// Acquirers holding or queued on `waiters`. While nonzero, a newcomer
    /// that would fit still queues, so released bytes reach the head.
    queued: usize,
}
/// Leaves the queue on every exit from the FIFO section, cancellation included.
struct Queued<'a>(&'a ByteGate);
impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.state.lock().queued -= 1;
    }
}
impl ByteGate {
    fn new(limit: usize) -> Arc<Self> {
        Self::build(limit, false)
    }
    fn published(limit: usize) -> Arc<Self> {
        Self::build(limit, true)
    }
    fn build(limit: usize, published: bool) -> Arc<Self> {
        Arc::new(Self {
            limit: limit.max(1),
            state: Mutex::new(Occupancy::default()),
            changed: Notify::new(),
            released: parking_lot::Condvar::new(),
            released_lock: parking_lot::Mutex::new(()),
            waiters: tokio::sync::Mutex::new(()),
            published,
        })
    }
    /// An empty lease: nothing to admit, every byte is charged by growth.
    fn lease(self: &Arc<Self>) -> BytePermit {
        BytePermit {
            gate: Arc::clone(self),
            bytes: 0,
        }
    }
    fn publish(&self, used: usize) {
        if self.published {
            config::metrics::VIX_EVAL_MEMORY_BYTES
                .with_label_values::<&str>(&[])
                .set(used.min(i64::MAX as usize) as i64);
        }
    }
    async fn acquire(self: &Arc<Self>, bytes: usize) -> anyhow::Result<BytePermit> {
        if bytes > self.limit {
            return Err(FetchBudgetExceeded {
                requested: bytes,
                budget: self.limit,
            }
            .into());
        }
        if let Some(permit) = self.admit_or_enqueue(bytes) {
            return Ok(permit);
        }
        let _queued = Queued(self);
        let _queue = self.waiters.lock().await;
        loop {
            // Register before checking capacity; notify_waiters cannot be lost.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(permit) = self.admit(bytes) {
                return Ok(permit);
            }
            changed.await;
        }
    }
    /// Admit when there is room and nobody is queued; otherwise enrol the
    /// caller in the queue under the same lock, so no later arrival can take
    /// the bytes it waits for.
    fn admit_or_enqueue(self: &Arc<Self>, bytes: usize) -> Option<BytePermit> {
        let mut state = self.state.lock();
        if state.queued == 0 && bytes <= self.limit - state.used {
            return Some(self.charge(&mut state, bytes));
        }
        state.queued += 1;
        None
    }
    /// The head of the queue admits as soon as there is room.
    fn admit(self: &Arc<Self>, bytes: usize) -> Option<BytePermit> {
        let mut state = self.state.lock();
        (bytes <= self.limit - state.used).then(|| self.charge(&mut state, bytes))
    }
    fn charge(self: &Arc<Self>, state: &mut Occupancy, bytes: usize) -> BytePermit {
        state.used += bytes;
        self.publish(state.used);
        BytePermit {
            gate: Arc::clone(self),
            bytes,
        }
    }
    fn release(&self, bytes: usize) {
        let used = {
            let mut state = self.state.lock();
            state.used -= bytes;
            state.used
        };
        self.publish(used);
        self.changed.notify_waiters();
        let _guard = self.released_lock.lock();
        self.released.notify_all();
    }
}

/// How long a growth may wait for released pool bytes before the evaluation
/// fails. Releases arrive continuously (evaluations finish in tens of ms), so
/// a pool that is merely busy serves a waiter quickly. One still full after
/// this is structurally oversubscribed (`ZO_VIX_SEARCH_CONCURRENCY` x the
/// measured per-evaluation memory exceeds `ZO_VIX_EVAL_MAX_BYTES`) or
/// deadlocked (every holder waiting on growth); waiting longer only delays
/// the failure, and the wait is paid by the query as a straggler follower.
const GROWTH_WAIT: Duration = Duration::from_millis(500);

struct BytePermit {
    gate: Arc<ByteGate>,
    bytes: usize,
}
impl BytePermit {
    /// Atomic, nonblocking high-water growth.
    fn try_resize(&mut self, bytes: usize) -> Result<(), EvaluationMemoryExhausted> {
        if bytes <= self.bytes {
            return Ok(());
        }
        let delta = bytes - self.bytes;
        let mut state = self.gate.state.lock();
        if delta > self.gate.limit - state.used {
            return Err(EvaluationMemoryExhausted {
                requested: bytes,
                limit: self.gate.limit,
            });
        }
        state.used += delta;
        self.gate.publish(state.used);
        self.bytes = bytes;
        Ok(())
    }
    /// High-water growth that waits (on a blocking thread) for releases up to
    /// `wait`, polling `cancelled` between wakeups. A target above the whole
    /// gate is refused at once (releases by others cannot help: this lease's
    /// own bytes stay charged); a cancelled operation stops waiting with its
    /// own error, not a refusal.
    fn resize(
        &mut self,
        bytes: usize,
        wait: Duration,
        cancelled: &dyn Fn() -> bool,
    ) -> anyhow::Result<()> {
        if bytes <= self.bytes {
            return Ok(());
        }
        let deadline = Instant::now() + wait;
        loop {
            let refused = match self.try_resize(bytes) {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            if bytes > self.gate.limit {
                return Err(refused.into());
            }
            if cancelled() {
                return Err(cancelled_error());
            }
            let now = Instant::now();
            if now >= deadline {
                config::metrics::VIX_EVAL_GROWTH_TIMEOUTS_TOTAL
                    .with_label_values::<&str>(&[])
                    .inc();
                return Err(refused.into());
            }
            // wait for a release (or 100 ms, to re-check cancellation)
            let mut guard = self.gate.released_lock.lock();
            let _ = self
                .gate
                .released
                .wait_for(&mut guard, (deadline - now).min(Duration::from_millis(100)));
        }
    }
}
impl Drop for BytePermit {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.gate.release(self.bytes);
        }
    }
}

/// Process-wide CPU concurrency gate for heavy in-memory posting decode and
/// intersection. Sized directly to `cfg.limit.cpu_num` (cgroup-aware) so high
/// IO evaluation concurrency (`ZO_VIX_SEARCH_CONCURRENCY`) keeps object-store
/// reads in flight without running hundreds of concurrent decoders on a small
/// CPU pool.
struct DecodeGate {
    limit: usize,
    used: parking_lot::Mutex<usize>,
    released: parking_lot::Condvar,
}

struct DecodePermit {
    gate: Arc<DecodeGate>,
}

impl Drop for DecodePermit {
    fn drop(&mut self) {
        let mut used = self.gate.used.lock();
        *used = used.saturating_sub(1);
        self.gate.released.notify_one();
    }
}

impl DecodeGate {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit: limit.max(1),
            used: parking_lot::Mutex::new(0),
            released: parking_lot::Condvar::new(),
        })
    }

    fn acquire(
        self: &Arc<Self>,
        cancelled: &dyn Fn() -> bool,
    ) -> vortex_index::Result<DecodePermit> {
        let mut used = self.used.lock();
        loop {
            if cancelled() {
                return Err(vortex_index::VixError::Cancelled);
            }
            if *used < self.limit {
                *used += 1;
                return Ok(DecodePermit {
                    gate: Arc::clone(self),
                });
            }
            let _ = self
                .released
                .wait_for(&mut used, Duration::from_millis(50));
        }
    }
}

static DECODE_GATE: LazyLock<Arc<DecodeGate>> =
    LazyLock::new(|| DecodeGate::new(config::get_config().limit.cpu_num.max(1)));

/// Index evaluation (`search`, KiB-sized point reads) and the DataFusion docs
/// scan (`scan`, multi-MiB batches) hold separate FIFO byte gates: queued
/// behind scan batches, the index path's reads waited for memory they did
/// not need. Each gate is `ZO_VIX_FETCH_MAX_BYTES`.
static SEARCH_FETCH_BYTES: LazyLock<Arc<ByteGate>> =
    LazyLock::new(|| ByteGate::new(config::get_config().common.vix_fetch_max_bytes));
static SCAN_FETCH_BYTES: LazyLock<Arc<ByteGate>> =
    LazyLock::new(|| ByteGate::new(config::get_config().common.vix_fetch_max_bytes));
static FETCH_COUNT: LazyLock<Option<Arc<Semaphore>>> = LazyLock::new(|| {
    let count = config::get_config().common.vix_fetch_concurrency;
    (count > 0).then(|| Arc::new(Semaphore::new(count)))
});
/// Measured memory of every evaluation in flight on this node. Readers charge
/// their ownership (retained metadata plus pending allocations, `ReaderMemory`)
/// here before allocating, by growth; nothing is declared at admission.
/// Admission is by count alone (`EVAL_COUNT`), so this pool is a hard ceiling
/// normal operation never reaches: `vix_eval_memory_bytes` shows how close.
static EVAL_BYTES: LazyLock<Arc<ByteGate>> =
    LazyLock::new(|| ByteGate::published(config::get_config().common.vix_eval_max_bytes));
static EVAL_COUNT: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    Arc::new(Semaphore::new(
        config::get_config().limit.vix_search_concurrency.max(1),
    ))
});

/// Evaluations a query keeps in flight regardless of how many queries share
/// the node: below this the per-file S3 chains of a small query would not
/// overlap at all.
const MIN_FAIR_SHARE: usize = 8;
/// How long a waiter sleeps before re-reading its share (another query may
/// have finished, raising it) when no completion woke it.
const FAIR_SHARE_RECHECK: Duration = Duration::from_millis(20);

/// Queries currently evaluating index files on this node.
static ACTIVE_EVALUATING_QUERIES: LazyLock<Arc<std::sync::atomic::AtomicUsize>> =
    LazyLock::new(|| Arc::new(std::sync::atomic::AtomicUsize::new(0)));

/// Background warmup yields before acquiring a slot while queries evaluate indexes.
pub(super) fn foreground_evaluation_active() -> bool {
    ACTIVE_EVALUATING_QUERIES.load(Ordering::Acquire) > 0
}

/// One query's share of the node's evaluation slots (`ZO_VIX_SEARCH_CONCURRENCY`).
///
/// The slot semaphore is FIFO: a query fanning out 192 files enqueues 192
/// acquires, and a 40-file query arriving behind eleven such dashboards
/// waited 8–24 s for its 0.5 s of work (prod 2026-09-30). Capping every
/// query at `max(MIN_FAIR_SHARE, slots / active_queries)` keeps the queue
/// short: a newcomer raises `active`, the incumbents stop acquiring above
/// their new share, and slots free within one evaluation.
pub(super) struct FairShare {
    slots: usize,
    active: Arc<std::sync::atomic::AtomicUsize>,
    in_flight: std::sync::atomic::AtomicUsize,
    released: Notify,
}

/// Guard of one admitted evaluation; dropping it wakes the next waiter.
pub(super) struct FairSlot(Arc<FairShare>);

impl Drop for FairSlot {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::AcqRel);
        self.0.released.notify_one();
    }
}

impl Drop for FairShare {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

impl FairShare {
    /// Register one evaluating query against the node-wide slot count.
    pub(super) fn enter() -> Arc<Self> {
        Self::enter_with(
            config::get_config().limit.vix_search_concurrency.max(1),
            Arc::clone(&ACTIVE_EVALUATING_QUERIES),
        )
    }

    fn enter_with(slots: usize, active: Arc<std::sync::atomic::AtomicUsize>) -> Arc<Self> {
        active.fetch_add(1, Ordering::AcqRel);
        Arc::new(Self {
            slots,
            active,
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            released: Notify::new(),
        })
    }

    /// This query's current cap on concurrent evaluations.
    pub(super) fn share(&self) -> usize {
        let active = self.active.load(Ordering::Acquire).max(1);
        (self.slots / active).max(MIN_FAIR_SHARE)
    }

    /// Wait until this query is below its share, then hold one evaluation.
    pub(super) async fn admit(self: &Arc<Self>) -> FairSlot {
        loop {
            let share = self.share();
            let current = self.in_flight.load(Ordering::Acquire);
            if current < share
                && self
                    .in_flight
                    .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                return FairSlot(Arc::clone(self));
            }
            // A release may land between the check and the wait; the timeout
            // also picks up shares raised by queries that finished.
            let _ = tokio::time::timeout(FAIR_SHARE_RECHECK, self.released.notified()).await;
        }
    }
}

/// Only actual blocking work owns this permit. Operation/source clones hold a
/// weak admission handle, so delayed IO cannot retain a completed eval's charge.
pub(super) struct EvaluationPermit {
    _count: OwnedSemaphorePermit,
    memory: Arc<EvaluationMemory>,
}

/// One evaluation's lease on the memory pool: the high-water mark of the
/// reader ownership (retained + pending) it has reported.
struct EvaluationMemory {
    bytes: Mutex<BytePermit>,
    refusal: Mutex<Option<EvaluationMemoryExhausted>>,
    /// How long a growth may wait for released bytes (see [`GROWTH_WAIT`]).
    growth_wait: Duration,
}

impl EvaluationMemory {
    fn try_check(&self, owned_bytes: usize) -> anyhow::Result<bool> {
        let Some(refusal) = self.refusal.try_lock() else {
            return Ok(false);
        };
        if let Some(error) = *refusal {
            return Err(error.into());
        }
        let Some(mut bytes) = self.bytes.try_lock() else {
            return Ok(false);
        };
        Ok(bytes.try_resize(owned_bytes).is_ok())
    }

    /// Charge `owned_bytes` of absolute reader ownership, waiting briefly for
    /// pool releases (see [`BytePermit::resize`]). A refusal is sticky: a
    /// reader that swallows the error cannot go on using unaccounted memory.
    fn check(&self, owned_bytes: usize, cancelled: &dyn Fn() -> bool) -> anyhow::Result<()> {
        let mut refusal = self.refusal.lock();
        if let Some(error) = *refusal {
            return Err(error.into());
        }
        let result = self
            .bytes
            .lock()
            .resize(owned_bytes, self.growth_wait, cancelled);
        if let Err(error) = &result {
            *refusal = error.downcast_ref::<EvaluationMemoryExhausted>().copied();
        }
        result
    }
}

impl EvaluationPermit {
    fn on(count: OwnedSemaphorePermit, pool: &Arc<ByteGate>, growth_wait: Duration) -> Self {
        Self {
            _count: count,
            memory: Arc::new(EvaluationMemory {
                bytes: Mutex::new(pool.lease()),
                refusal: Mutex::new(None),
                growth_wait,
            }),
        }
    }

    /// Charge bytes the evaluation will own outside any reader (a whole
    /// object it is about to load), before loading them.
    pub(super) fn reserve_owned(&self, owned_bytes: usize) -> anyhow::Result<()> {
        self.memory.check(owned_bytes, &|| false)
    }

    pub(super) fn check_refusal(&self) -> anyhow::Result<()> {
        match *self.memory.refusal.lock() {
            Some(error) => Err(vortex_index::VixError::Callback(error.into()).into()),
            None => Ok(()),
        }
    }
}

/// Test-only: a permit on a private pool of exactly `limit` bytes.
#[cfg(test)]
pub(super) fn try_acquire_evaluation_under(limit: usize) -> Option<EvaluationPermit> {
    let count = Arc::clone(&EVAL_COUNT).try_acquire_owned().ok()?;
    Some(EvaluationPermit::on(
        count,
        &ByteGate::new(limit),
        GROWTH_WAIT,
    ))
}

/// Optional background work: a free slot or nothing, never queued.
pub(super) fn try_acquire_evaluation() -> Option<EvaluationPermit> {
    let count = Arc::clone(&EVAL_COUNT).try_acquire_owned().ok()?;
    Some(EvaluationPermit::on(count, &EVAL_BYTES, GROWTH_WAIT))
}

/// Admission by count alone (`ZO_VIX_SEARCH_CONCURRENCY`); memory is charged
/// by growth as the reader measures it.
pub(super) async fn acquire_evaluation(
    operation: &Arc<ReadOperation>,
) -> anyhow::Result<EvaluationPermit> {
    let start = Instant::now();
    let result = tokio::select! {
        biased;
        _ = operation.cancelled() => Err(cancelled_error()),
        count = Arc::clone(&EVAL_COUNT).acquire_owned() => {
            count.map(|count| EvaluationPermit::on(count, &EVAL_BYTES, GROWTH_WAIT)).map_err(Into::into)
        }
    };
    let elapsed = micros(start);
    operation.record(|stats| {
        stats
            .evaluation_queue_micros
            .fetch_add(elapsed, Ordering::Relaxed);
    });
    result
}

fn micros(start: Instant) -> u64 {
    start.elapsed().as_micros().min(u64::MAX as u128) as u64
}

fn record_physical(path: &'static str, operation: Option<&Arc<ReadOperation>>, read: &RangeRead) {
    let bytes = read.bytes.len() as u64;
    config::metrics::VIX_PHYSICAL_READS_TOTAL
        .with_label_values(&[path, read.source.as_str()])
        .inc();
    config::metrics::VIX_PHYSICAL_BYTES_TOTAL
        .with_label_values(&[path, read.source.as_str()])
        .inc_by(bytes);
    if let Some(operation) = operation {
        operation.record(|stats| {
            stats.physical_fetches.fetch_add(1, Ordering::Relaxed);
            stats.physical_bytes.fetch_add(bytes, Ordering::Relaxed);
            let (count, size) = match read.source {
                RangeSource::Memory => (&stats.memory_fetches, &stats.memory_bytes),
                RangeSource::Disk => (&stats.disk_fetches, &stats.disk_bytes),
                RangeSource::Block => (&stats.block_fetches, &stats.block_bytes),
                RangeSource::Remote => (&stats.remote_fetches, &stats.remote_bytes),
                RangeSource::ObjectStore => {
                    (&stats.object_store_fetches, &stats.object_store_bytes)
                }
            };
            count.fetch_add(1, Ordering::Relaxed);
            size.fetch_add(bytes, Ordering::Relaxed);
            stats
                .remote_physical_bytes
                .fetch_add(read.remote_physical_bytes, Ordering::Relaxed);
        });
    }
}

struct FetchTimer {
    start: Instant,
    path: &'static str,
    operation: Option<Arc<ReadOperation>>,
    active: bool,
}
impl Drop for FetchTimer {
    fn drop(&mut self) {
        let elapsed = micros(self.start);
        let phase = if self.active { "active" } else { "queue" };
        config::metrics::VIX_FETCH_TIME_MICROS_TOTAL
            .with_label_values(&[self.path, phase])
            .inc_by(elapsed);
        if let Some(operation) = &self.operation {
            operation.record(|stats| {
                let counter = if self.active {
                    &stats.active_micros
                } else {
                    &stats.queue_micros
                };
                counter.fetch_add(elapsed, Ordering::Relaxed);
            });
        }
    }
}

/// Separate gate waits from the existing combined queue timer. Borrow the
/// operation so instrumentation does not add an owner or extend its lifetime.
/// Dropping a pending acquisition records its elapsed wait as well.
struct FetchAdmissionTimer<'a> {
    start: Instant,
    path: &'static str,
    operation: Option<&'a ReadOperation>,
    bytes: bool,
}
impl Drop for FetchAdmissionTimer<'_> {
    fn drop(&mut self) {
        let elapsed = micros(self.start);
        let phase = if self.bytes {
            "byte_queue"
        } else {
            "count_queue"
        };
        config::metrics::VIX_FETCH_TIME_MICROS_TOTAL
            .with_label_values(&[self.path, phase])
            .inc_by(elapsed);
        if let Some(operation) = self.operation {
            operation.record(|stats| {
                let counter = if self.bytes {
                    &stats.byte_queue_micros
                } else {
                    &stats.count_queue_micros
                };
                counter.fetch_add(elapsed, Ordering::Relaxed);
            });
        }
    }
}

/// Maximum single coalesced physical range span (4 MiB): prevents multi-gap
/// snowballing past wave memory bounds and keeping single GETs bounded.
const MAX_COALESCED_RANGE_BYTES: u64 = 4 * 1024 * 1024;
/// Small coalesced spans (up to 256 KiB, where S3 transfer time is still far below
/// an extra Range GET RTT) bridge freely within `max_gap` without enforcing the
/// read-amplification ratio; larger spans enforce <= 1.5x amplification.
const COALESCE_SMALL_SPAN_BYTES: u64 = 256 * 1024;

/// Coalesce using the object_store gap policy capped at `max_gap`, but never
/// create a physical request larger than the process byte ceiling. The
/// resulting total is the reservation: slices retain their coalesced owner,
/// including gap bytes.
fn plan_ranges(
    ranges: &[Range<u64>],
    size: u64,
    budget: usize,
    max_gap: u64,
) -> anyhow::Result<(Vec<Range<u64>>, usize)> {
    // Bound bookkeeping as well as payload. Duplicated/empty ranges must not
    // admit an unbounded Vec of Bytes behind a tiny coalesced byte total.
    let overhead = ranges
        .len()
        .checked_mul(2 * std::mem::size_of::<Bytes>() + 3 * std::mem::size_of::<Range<u64>>())
        .unwrap_or(usize::MAX);
    if overhead > budget {
        return Err(FetchBudgetExceeded {
            requested: overhead,
            budget,
        }
        .into());
    }
    let mut sorted = ranges.to_vec();
    for range in &sorted {
        anyhow::ensure!(
            range.start <= range.end && range.end <= size,
            "invalid VIX range {range:?} for size {size}"
        );
    }
    sorted.retain(|range| range.start != range.end);
    sorted.sort_unstable_by_key(|range| range.start);
    let mut physical: Vec<Range<u64>> = Vec::with_capacity(sorted.len());
    for range in sorted {
        if let Some(last) = physical.last_mut() {
            let end = last.end.max(range.end);
            if range.start <= last.end {
                last.end = end;
                continue;
            }
        }
        physical.push(range);
    }
    let mut bytes = physical
        .iter()
        .try_fold(overhead, |total, range| {
            usize::try_from(range.end - range.start)
                .ok()
                .and_then(|size| total.checked_add(size))
        })
        .ok_or_else(|| anyhow::anyhow!("VIX range byte sum overflows address space"))?;
    if bytes > budget {
        return Err(FetchBudgetExceeded {
            requested: bytes,
            budget,
        }
        .into());
    }
    // Spend only spare budget on coalescing gaps. A batch whose payload fits
    // must split backend requests rather than fail because optional gaps do not.
    let max_gap = max_gap.min(object_store::OBJECT_STORE_COALESCE_DEFAULT);
    let mut coalesced: Vec<Range<u64>> = Vec::with_capacity(physical.len());
    let mut coalesced_useful: Vec<u64> = Vec::with_capacity(physical.len());
    for range in physical {
        let range_len = range.end - range.start;
        if let Some(last) = coalesced.last_mut() {
            let gap = range.start - last.end;
            let new_span = range.end - last.start;
            let new_useful = *coalesced_useful.last().unwrap() + range_len;
            let new_gap_total = new_span - new_useful;
            let amp_ok = new_span <= COALESCE_SMALL_SPAN_BYTES
                || new_gap_total.saturating_mul(2) <= new_useful;
            if gap <= max_gap
                && gap <= (budget - bytes) as u64
                && new_span <= MAX_COALESCED_RANGE_BYTES
                && amp_ok
            {
                last.end = range.end;
                *coalesced_useful.last_mut().unwrap() = new_useful;
                bytes += gap as usize;
                continue;
            }
        }
        coalesced.push(range);
        coalesced_useful.push(range_len);
    }
    Ok((coalesced, bytes))
}

#[derive(Clone)]
enum Backend {
    Ladder {
        account: String,
        location: Path,
    },
    Store {
        store: Arc<dyn ObjectStore>,
        location: Path,
    },
    /// The block tier of the cache ladder on a cache the test owns: the
    /// process-wide one exists only where the node configuration enables it.
    #[cfg(test)]
    Blocks {
        blocks: Arc<infra::cache::file_data::block::BlockCache>,
        key: String,
        remote:
            Arc<dyn Fn(Range<u64>) -> infra::cache::file_data::block::FetchFuture + Send + Sync>,
    },
}
impl Backend {
    async fn fetch(
        &self,
        range: Range<u64>,
        owner: Arc<dyn Send + Sync>,
    ) -> anyhow::Result<RangeRead> {
        let max_bytes = range.end - range.start;
        Ok(match self {
            Self::Ladder { account, location } => {
                infra::cache::storage::get_range_classified(account, location, range, Some(owner))
                    .await?
            }
            Self::Store { store, location } => RangeRead {
                bytes: infra::cache::storage::range_bytes_with_owner(
                    store
                        .get_opts(
                            location,
                            object_store::GetOptions {
                                range: Some(range.into()),
                                ..Default::default()
                            },
                        )
                        .await?,
                    Some(owner),
                    max_bytes,
                )
                .await?,
                source: RangeSource::ObjectStore,
                remote_physical_bytes: 0,
            },
            #[cfg(test)]
            Self::Blocks {
                blocks,
                key,
                remote,
            } => {
                let read = blocks
                    .read_through(key, range, Some(owner), remote.as_ref())
                    .await?;
                RangeRead {
                    bytes: read.bytes,
                    source: RangeSource::Block,
                    remote_physical_bytes: read.remote_bytes,
                }
            }
        })
    }
}

struct ActiveFetch {
    _count: Option<OwnedSemaphorePermit>,
    _bytes: Arc<BytePermit>,
    _timer: FetchTimer,
}

async fn physical_fetch(
    backend: &Backend,
    range: Range<u64>,
    path: &'static str,
    operation: Option<&Arc<ReadOperation>>,
    reservation: Arc<BytePermit>,
    timeout: Option<Duration>,
) -> anyhow::Result<Bytes> {
    let queue = FetchTimer {
        start: Instant::now(),
        path,
        operation: operation.cloned(),
        active: false,
    };
    let count = match FETCH_COUNT.as_ref() {
        Some(gate) => {
            let gate = Arc::clone(gate);
            let admission = FetchAdmissionTimer {
                start: Instant::now(),
                path,
                operation: operation.map(Arc::as_ref),
                bytes: false,
            };
            let permit = admission_wait(
                timeout,
                "a fetch slot (ZO_VIX_FETCH_CONCURRENCY)",
                gate.acquire_owned(),
            )
            .await??;
            drop(admission);
            Some(permit)
        }
        None => None,
    };
    drop(queue);
    let active: Arc<dyn Send + Sync> = Arc::new(ActiveFetch {
        _count: count,
        _bytes: reservation,
        _timer: FetchTimer {
            start: Instant::now(),
            path,
            operation: operation.cloned(),
            active: true,
        },
    });
    let expected = range.end - range.start;
    let read = match timeout {
        None => backend.fetch(range, active).await?,
        Some(timeout) => tokio::time::timeout(timeout, backend.fetch(range, active))
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "vix range fetch timed out after {timeout:?} (ZO_VIX_FETCH_TIMEOUT)"
                )
            })??,
    };
    anyhow::ensure!(
        read.bytes.len() as u64 == expected,
        "short VIX range response: expected {expected}, received {}",
        read.bytes.len()
    );
    record_physical(path, operation, &read);
    Ok(read.bytes)
}

/// `ZO_VIX_FETCH_TIMEOUT`; `None` when it is 0.
fn fetch_timeout() -> Option<Duration> {
    let seconds = config::get_config().limit.vix_fetch_timeout;
    (seconds > 0).then(|| Duration::from_secs(seconds))
}

/// Bound one admission wait of a fetch by the fetch timeout. The wait and
/// the active fetch are bounded separately, so a busy gate does not shorten
/// the IO it admits; but a gate that admits nothing for a whole timeout is
/// not busy, it is stuck, and a fetch without an operation (a plan-time
/// probe) has no other way out of the wait: it would hold its blocking
/// thread for good.
async fn admission_wait<T>(
    timeout: Option<Duration>,
    resource: &'static str,
    wait: impl Future<Output = T>,
) -> anyhow::Result<T> {
    match timeout {
        None => Ok(wait.await),
        Some(timeout) => tokio::time::timeout(timeout, wait).await.map_err(|_| {
            config::metrics::VIX_FETCH_ADMISSION_TIMEOUTS_TOTAL
                .with_label_values::<&str>(&[])
                .inc();
            anyhow::anyhow!(
                "vix range fetch waited {timeout:?} for {resource} without being admitted \
                 (ZO_VIX_FETCH_TIMEOUT)"
            )
        }),
    }
}

/// Blocking threads the plan-time sidecar probes (per-file bloom, row
/// order) may hold at once, process-wide. A probe parks its thread on a
/// fetch, and that fetch's local read needs a thread of the same pool: with
/// every thread held by probes no read runs and every probe ends in a fetch
/// timeout. A quarter of the pool leaves the reads, the index evaluations
/// (`ZO_VIX_SEARCH_CONCURRENCY`) and DNS lookups their threads however many
/// queries probe at once.
static PROBE_SLOTS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    let pool = config::get_config().limit.grpc_runtime_blocking_worker_num;
    Arc::new(Semaphore::new((pool / 4).max(1)))
});

#[derive(Debug)]
pub(crate) enum ProbeError {
    /// The deadline passed before the probe returned. One that had started
    /// finishes in the background; one that had not never runs.
    Deadline,
    Join(tokio::task::JoinError),
}
impl std::fmt::Display for ProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Deadline => f.write_str("deadline passed before the probe returned"),
            Self::Join(error) => write!(f, "probe task failed: {error}"),
        }
    }
}
impl std::error::Error for ProbeError {}

/// Run a synchronous sidecar probe on the blocking pool under the
/// process-wide probe limit. Dropping the returned future, like `deadline`,
/// abandons the probe: one still waiting for a slot or a thread never runs.
pub(crate) async fn run_probe<T: Send + 'static>(
    deadline: Option<tokio::time::Instant>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ProbeError> {
    run_probe_on(&PROBE_SLOTS, deadline, work).await
}

async fn run_probe_on<T: Send + 'static>(
    slots: &Arc<Semaphore>,
    deadline: Option<tokio::time::Instant>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ProbeError> {
    let run = async {
        let slot = Arc::clone(slots)
            .acquire_owned()
            .await
            .expect("the probe semaphore is never closed");
        // The slot covers the blocking thread: a probe abandoned in the
        // queue gives it back at once, a running one when it returns.
        infra::runtime::spawn_blocking_owned(slot, work)
            .await
            .map_err(ProbeError::Join)
    };
    match deadline {
        None => run.await,
        Some(deadline) => tokio::time::timeout_at(deadline, run)
            .await
            .map_err(|_| ProbeError::Deadline)?,
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_ranges(
    handle: &Handle,
    path: &'static str,
    gate: &'static Arc<ByteGate>,
    operation: Option<Arc<ReadOperation>>,
    backend: Backend,
    size: u64,
    ranges: Vec<Range<u64>>,
    max_gap: u64,
    timeout: Option<Duration>,
) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
    let (mut tx, rx) = tokio::sync::oneshot::channel();
    handle.spawn(async move {
        let work = async {
            let (physical, bytes) = plan_ranges(&ranges, size, gate.limit, max_gap)?;
            let queue = FetchTimer {
                start: Instant::now(),
                path,
                operation: operation.clone(),
                active: false,
            };
            let admission = FetchAdmissionTimer {
                start: Instant::now(),
                path,
                operation: operation.as_deref(),
                bytes: true,
            };
            let permit = admission_wait(
                timeout,
                "fetch bytes (ZO_VIX_FETCH_MAX_BYTES)",
                gate.acquire(bytes),
            )
            .await??;
            drop(admission);
            let reservation = Arc::new(permit);
            drop(queue);
            // Each coalesced backend request gets its own count permit. There is
            // no outer batch permit that could deadlock subordinate admission.
            let fetched: Vec<Bytes> = futures::stream::iter(physical.iter().cloned())
                .map(|range| {
                    physical_fetch(
                        &backend,
                        range,
                        path,
                        operation.as_ref(),
                        Arc::clone(&reservation),
                        timeout,
                    )
                })
                .buffered(64)
                .try_collect()
                .await?;
            let mut result = Vec::with_capacity(ranges.len());
            for range in &ranges {
                if range.is_empty() {
                    result.push(Bytes::new());
                    continue;
                }
                let index = physical.partition_point(|physical| physical.start <= range.start) - 1;
                let start = (range.start - physical[index].start) as usize;
                let end = (range.end - physical[index].start) as usize;
                result.push(fetched[index].slice(start..end));
            }
            let logical_bytes: u64 = result.iter().map(|bytes| bytes.len() as u64).sum();
            config::metrics::VIX_FETCH_COUNT_TOTAL
                .with_label_values(&[path])
                .inc_by(result.len() as u64);
            config::metrics::VIX_FETCH_BYTES_TOTAL
                .with_label_values(&[path])
                .inc_by(logical_bytes);
            if let Some(operation) = &operation {
                operation.record(|stats| {
                    stats.batches.fetch_add(1, Ordering::Relaxed);
                    stats
                        .fetches
                        .fetch_add(result.len() as u64, Ordering::Relaxed);
                    stats.bytes.fetch_add(logical_bytes, Ordering::Relaxed);
                });
            }
            Ok::<_, anyhow::Error>((result, reservation))
        };
        let result = tokio::select! {
            biased;
            _ = tx.closed() => return,
            _ = cancelled(operation.as_ref()) => Err(cancelled_error()),
            result = work => result,
        };
        // Reservation travels with the result until the receiver consumes it.
        let _ = tx.send(result);
    });
    async move {
        // Delivery ends the fetch lease. Reader-cache accounting and the
        // caller's evaluation/scan reservations govern buffers retained after
        // this point; cached Bytes must not pin a fetch lease and deadlock IO.
        let (result, _reservation) = rx.await.map_err(|_| cancelled_error())??;
        Ok(result)
    }
    .boxed()
}

/// Immutable reusable identity. `operation` is populated only in ephemeral
/// `for_current_operation` clones, never in the source stored by a cached reader.
#[derive(Clone)]
pub struct LadderRangeSource {
    backend: Backend,
    size: u64,
    handle: Handle,
    operation: Option<Arc<ReadOperation>>,
}
impl LadderRangeSource {
    pub fn new(account: String, file: &str, size: u64, handle: Handle) -> Self {
        Self {
            backend: Backend::Ladder {
                account,
                location: Path::from(file),
            },
            size,
            handle,
            operation: None,
        }
    }
}
impl VixRangeSource for LadderRangeSource {
    fn len(&self) -> u64 {
        self.size
    }
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + match &self.backend {
                Backend::Ladder { account, location } => {
                    account.capacity() + location.as_ref().len()
                }
                Backend::Store { .. } => 0,
                #[cfg(test)]
                Backend::Blocks { .. } => 0,
            }
    }
    fn for_current_operation(&self) -> Option<Arc<dyn VixRangeSource>> {
        let mut bound = self.clone();
        bound.operation = current_operation().or_else(|| self.operation.clone());
        bound.operation.as_ref()?;
        Some(Arc::new(bound))
    }
    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let future = self.fetch_many(vec![range]);
        async move { Ok(future.await?.remove(0)) }.boxed()
    }
    fn fetch_many(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        self.fetch_many_sparse(ranges, object_store::OBJECT_STORE_COALESCE_DEFAULT)
    }
    fn fetch_many_sparse(
        &self,
        ranges: Vec<Range<u64>>,
        max_gap: u64,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        spawn_ranges(
            &self.handle,
            "search",
            &SEARCH_FETCH_BYTES,
            current_operation().or_else(|| self.operation.clone()),
            self.backend.clone(),
            self.size,
            ranges,
            max_gap,
            fetch_timeout(),
        )
    }
    fn describe(&self) -> String {
        match &self.backend {
            Backend::Ladder { location, .. } => location.to_string(),
            _ => unreachable!(),
        }
    }
}

#[derive(Clone)]
pub struct StoreRangeSource {
    backend: Backend,
    size: u64,
    handle: Handle,
    operation: Option<Arc<ReadOperation>>,
}
impl StoreRangeSource {
    pub fn new(store: Arc<dyn ObjectStore>, location: Path, size: u64, handle: Handle) -> Self {
        Self {
            backend: Backend::Store { store, location },
            size,
            handle,
            operation: None,
        }
    }
}
impl VixRangeSource for StoreRangeSource {
    fn len(&self) -> u64 {
        self.size
    }
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + match &self.backend {
                Backend::Store { location, .. } => location.as_ref().len(),
                Backend::Ladder { .. } => 0,
                #[cfg(test)]
                Backend::Blocks { .. } => 0,
            }
    }
    fn for_current_operation(&self) -> Option<Arc<dyn VixRangeSource>> {
        let mut bound = self.clone();
        bound.operation = current_operation().or_else(|| self.operation.clone());
        bound.operation.as_ref()?;
        Some(Arc::new(bound))
    }
    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let future = self.fetch_many(vec![range]);
        async move { Ok(future.await?.remove(0)) }.boxed()
    }
    fn fetch_many(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        self.fetch_many_sparse(ranges, object_store::OBJECT_STORE_COALESCE_DEFAULT)
    }
    fn fetch_many_sparse(
        &self,
        ranges: Vec<Range<u64>>,
        max_gap: u64,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        spawn_ranges(
            &self.handle,
            "scan",
            &SCAN_FETCH_BYTES,
            current_operation().or_else(|| self.operation.clone()),
            self.backend.clone(),
            self.size,
            ranges,
            max_gap,
            fetch_timeout(),
        )
    }
    fn describe(&self) -> String {
        match &self.backend {
            Backend::Store { location, .. } => location.to_string(),
            _ => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use object_store::{ObjectStoreExt, memory::InMemory};

    use super::*;

    #[test]
    fn residual_pool_refusal_falls_back_and_releases_high_water_lease() {
        use arrow::{
            array::{BooleanArray, BooleanBufferBuilder, Int64Array, RecordBatch, StringArray},
            buffer::BooleanBuffer,
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixDocs, VixReader, VixWriter, VixWriterOptions};

        use super::super::residual::{RESIDUAL_SELECT_MAX_BYTES, Refusal, refine_select_streaming};
        use crate::index::{Condition, IndexCondition};
        let rows = 8193;
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|row| row as i64 + 1),
                )),
                Arc::new(StringArray::from_iter_values((0..rows).map(|row| {
                    let phrase = if row % 3 == 0 {
                        "alpha beta"
                    } else {
                        "alpha gap beta"
                    };
                    format!("{phrase} {row:08} {}", "payload".repeat(16))
                }))),
            ],
        )
        .unwrap();
        let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
        writer
            .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; rows]), None)
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let data = Bytes::from(data);
        let reader = VixReader::open_with_index(data.clone(), index.map(Bytes::from)).unwrap();
        reader.docs_schema().unwrap();
        let selected = BooleanBuffer::new_set(rows);
        let condition = IndexCondition {
            conditions: vec![Condition::MatchAll("alpha beta".into())],
        };
        let scope = vec!["body".to_owned()];
        let pool = ByteGate::new(reader.memory_peak() + 256 * 1024);
        let count = Arc::new(Semaphore::new(1));
        let permit = evaluation_fixture(&pool, &count);
        let operation = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let result = operation
            .run_evaluation(&permit, || {
                refine_select_streaming(
                    &reader,
                    &condition,
                    &[0],
                    &scope,
                    &selected,
                    RESIDUAL_SELECT_MAX_BYTES,
                )
            })
            .unwrap();
        assert_eq!(result, Err(Refusal::TooManyBytes));
        let error = permit.check_refusal().unwrap_err();
        assert!(super::super::requires_exact_scan(&error));
        assert!(
            pool.state.lock().used > 0,
            "evaluation keeps the admitted high water until permit drop"
        );
        drop(permit);
        assert_eq!(pool.state.lock().used, 0);
        assert_eq!(count.available_permits(), 1);
        // Existing exact-scan fallback evaluates the complete unchanged candidate set.
        let docs = VixDocs::open(data).unwrap();
        let mut exact = BooleanBufferBuilder::new(rows);
        docs.scan_docs_selection_opts(
            None,
            Some(vortex::scan::selection::Selection::IncludeRoaring(
                (0..rows as u64).collect(),
            )),
            None,
            &[],
            None,
            0,
            &mut |batch| {
                let values = condition
                    .to_physical_expr(batch.schema().as_ref(), &scope)?
                    .evaluate(&batch)?
                    .into_array(batch.num_rows())?;
                let values = values.as_any().downcast_ref::<BooleanArray>().unwrap();
                for value in values.iter() {
                    exact.append(value == Some(true));
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            exact.finish(),
            BooleanBuffer::collect_bool(rows, |row| row % 3 == 0)
        );
        assert_eq!(selected.count_set_bits(), rows);
        // Cancellation is an error, not a successful prefix or a budget refusal.
        let pool = ByteGate::new(64 * 1024 * 1024);
        let permit = evaluation_fixture(&pool, &count);
        let operation = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let result = operation.run_evaluation(&permit, || {
            reader.filter_docs_columns_rows(
                &["body"],
                &selected,
                RESIDUAL_SELECT_MAX_BYTES,
                &mut |batch| {
                    operation.cancel();
                    Ok(BooleanArray::from(vec![true; batch.num_rows()]))
                },
            )
        });
        assert!(matches!(
            result.unwrap_err().downcast_ref::<vortex_index::VixError>(),
            Some(vortex_index::VixError::Cancelled)
        ));
        assert!(permit.check_refusal().is_ok());
        drop(permit);
        assert_eq!(pool.state.lock().used, 0);
        assert_eq!(count.available_permits(), 1);
    }

    fn evaluation_fixture(pool: &Arc<ByteGate>, count: &Arc<Semaphore>) -> EvaluationPermit {
        evaluation_fixture_waiting(pool, count, Duration::from_millis(50))
    }

    fn evaluation_fixture_waiting(
        pool: &Arc<ByteGate>,
        count: &Arc<Semaphore>,
        growth_wait: Duration,
    ) -> EvaluationPermit {
        EvaluationPermit::on(
            Arc::clone(count).try_acquire_owned().unwrap(),
            pool,
            growth_wait,
        )
    }

    /// A lone query owns every slot; a second query halves both shares, and
    /// an incumbent above its new share waits until one of its own
    /// evaluations finishes, while the newcomer is admitted at once.
    #[tokio::test(start_paused = true)]
    async fn fair_share_splits_slots_between_active_queries() {
        let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let first = FairShare::enter_with(16, Arc::clone(&active));
        assert_eq!(first.share(), 16);
        let mut held: Vec<FairSlot> = Vec::new();
        for _ in 0..12 {
            held.push(first.admit().await);
        }

        let second = FairShare::enter_with(16, Arc::clone(&active));
        assert_eq!(first.share(), 8);
        assert_eq!(second.share(), 8);
        // the newcomer gets its share immediately
        let mut newcomer = Vec::new();
        for _ in 0..8 {
            newcomer.push(
                tokio::time::timeout(Duration::from_millis(1), second.admit())
                    .await
                    .expect("newcomer admitted without waiting"),
            );
        }
        // the incumbent (12 in flight > share 8) is held back ...
        let blocked = tokio::spawn({
            let first = Arc::clone(&first);
            async move { first.admit().await }
        });
        tokio::time::advance(FAIR_SHARE_RECHECK * 3).await;
        assert!(
            !blocked.is_finished(),
            "incumbent above its share must wait"
        );
        // ... until it drops below the share: releasing 5 leaves 7 < 8
        held.truncate(7);
        tokio::time::advance(FAIR_SHARE_RECHECK * 2).await;
        let _slot = blocked.await.unwrap();
        assert_eq!(first.in_flight.load(Ordering::Acquire), 8);

        // the second query finishing restores the first's full share
        drop(newcomer);
        drop(second);
        assert_eq!(active.load(Ordering::Acquire), 1);
        assert_eq!(first.share(), 16);
    }

    /// Many queries never starve each other below the minimum share.
    #[test]
    fn fair_share_keeps_a_minimum_under_heavy_sharing() {
        let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let shares: Vec<_> = (0..40)
            .map(|_| FairShare::enter_with(192, Arc::clone(&active)))
            .collect();
        assert_eq!(shares[0].share(), MIN_FAIR_SHARE);
        drop(shares);
        assert_eq!(active.load(Ordering::Acquire), 0);
    }

    #[test]
    fn topn_memo_and_retained_postings_share_one_evaluation_budget() {
        use std::sync::atomic::AtomicUsize;

        use arrow::{
            array::{Int64Array, RecordBatch, StringArray},
            buffer::BooleanBuffer,
            datatypes::{DataType, Field, Schema},
        };
        use vortex_index::{VixQuery, VixReadOperation, VixReader, VixWriter, VixWriterOptions};

        struct ObservedOperation {
            operation: Arc<ReadOperation>,
            last: AtomicUsize,
            optional: Mutex<Vec<usize>>,
        }
        impl VixReadOperation for ObservedOperation {
            fn is_cancelled(&self) -> bool {
                self.operation.is_cancelled()
            }
            fn check_memory(&self, owned: usize) -> vortex_index::Result<()> {
                self.operation.check_memory(owned)?;
                self.last.store(owned, Ordering::SeqCst);
                Ok(())
            }
            fn try_check_memory(&self, owned: usize) -> vortex_index::Result<bool> {
                let admitted = self.operation.try_check_memory(owned)?;
                if admitted {
                    self.optional.lock().push(owned);
                }
                Ok(admitted)
            }
        }
        // An empty bitmap issues an exact zero-growth ReaderMemory snapshot.
        fn owned(reader: &VixReader, operation: &ObservedOperation) -> usize {
            drop(
                reader
                    .retain_query_bitmap(BooleanBuffer::new_unset(0))
                    .unwrap(),
            );
            operation.last.load(Ordering::SeqCst)
        }
        const ROWS: usize = 600_003;
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("filter", DataType::Utf8, false),
            Field::new("group", DataType::Utf8, false),
        ]));
        let chosen =
            |row: usize| (row.wrapping_mul(1_664_525).wrapping_add(1_013_904_223) >> 16) & 1 == 0;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values((1..=ROWS as i64).rev())),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|row| if chosen(row) { "yes" } else { "no" }),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|row| ["a", "b", "c"][row % 3]),
                )),
            ],
        )
        .unwrap();
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                postings_plist_min_docs: 1,
                docs_chunk_max_rows: 90_001,
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(
                &batch,
                &StringArray::from_iter_values(std::iter::repeat_n("{}", ROWS)),
                None,
            )
            .unwrap();
        let (data, index) = writer.finish().unwrap();
        let reader = VixReader::open_ranged_with_index_sidecar_first(
            vortex_index::BytesRangeSource::new("data", data.into()),
            index.map(|bytes| vortex_index::BytesRangeSource::new("index", bytes.into())),
            true,
        )
        .unwrap();
        let pool = ByteGate::new(256 * 1024 * 1024);
        let count = Arc::new(Semaphore::new(1));
        let permit = evaluation_fixture(&pool, &count);
        let operation = Arc::new(ObservedOperation {
            operation: ReadOperation::new(Arc::new(FetchStats::default()), None)
                .for_evaluation(&permit),
            last: AtomicUsize::new(0),
            optional: Mutex::new(Vec::new()),
        });
        vortex_index::with_read_operation(operation.clone(), || {
            let query = VixQuery::Exact {
                field: "filter".into(),
                token: b"yes".to_vec(),
            };
            let bitmap = reader
                .retain_query_bitmap(reader.eval(&query).unwrap())
                .unwrap();
            let bitmap_charge = bitmap.as_ref().inner().capacity();
            let topn = || {
                let mut rows = super::super::collect::simple_top_n(
                    &reader,
                    bitmap.as_ref(),
                    &["group".into()],
                    10,
                    false,
                )
                .unwrap();
                rows.sort();
                rows
            };
            let expected = topn(); // Warm lazy metadata before comparing ownership.
            let cursor = reader.single_term_plist_cursor(&query).unwrap().unwrap();
            let baseline = owned(&reader, &operation);
            cursor.ranks(&[200_000, 400_000, 599_000]).unwrap();
            let with_cursor = owned(&reader, &operation);
            let cursor_charge = with_cursor.checked_sub(baseline).unwrap();
            assert!(
                cursor_charge > 0,
                "fixture must retain a remote postings window"
            );
            operation.optional.lock().clear();
            assert_eq!(topn(), expected);
            let combined = operation.optional.lock().clone();
            assert!(
                combined.len() > 1,
                "TopN must admit memo metadata and payloads"
            );
            assert_eq!(
                owned(&reader, &operation),
                with_cursor,
                "memo releases while cursor stays alive"
            );
            assert!(pool.state.lock().used >= *combined.iter().max().unwrap());
            drop(cursor);
            assert_eq!(
                owned(&reader, &operation),
                baseline,
                "cursor releases its own window"
            );
            operation.optional.lock().clear();
            assert_eq!(topn(), expected);
            let memo_only = operation.optional.lock().clone();
            assert_eq!(combined.len(), memo_only.len());
            for (both, memo) in combined.iter().zip(&memo_only) {
                assert_eq!(
                    both - memo,
                    cursor_charge,
                    "every memo admission includes the live postings window exactly once"
                );
            }
            assert_eq!(owned(&reader, &operation), baseline);
            eprintln!(
                "combined TopN/postings: cursor={cursor_charge}, memo_admissions={}, combined_max={}, memo_only_max={}",
                combined.len(),
                combined.iter().max().unwrap(),
                memo_only.iter().max().unwrap()
            );
            drop(bitmap);
            assert_eq!(
                owned(&reader, &operation),
                baseline - bitmap_charge,
                "all evaluation-local owners released"
            );
        });
        permit.check_refusal().unwrap();
        drop(permit);
        assert_eq!(
            pool.state.lock().used,
            0,
            "high-water lease releases at evaluation end"
        );
    }

    #[test]
    fn optional_plist_memory_refusal_keeps_the_evaluation_usable() {
        use vortex_index::VixReadOperation;

        let pool = ByteGate::new(32);
        let count = Arc::new(Semaphore::new(2));
        let permit = evaluation_fixture(&pool, &count);
        let other = evaluation_fixture(&pool, &count);
        let root = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let operation = root.for_evaluation(&permit);
        operation.check_memory(8).unwrap();
        other.reserve_owned(20).unwrap();
        assert!(!operation.try_check_memory(16).unwrap());
        assert!(!operation.try_check_memory(33).unwrap());
        assert_eq!(pool.state.lock().used, 28);
        assert!(permit.check_refusal().is_ok());
        operation.check_memory(12).unwrap();
        assert_eq!(pool.state.lock().used, 32);
        drop(other);
        assert!(operation.try_check_memory(24).unwrap());
        assert_eq!(pool.state.lock().used, 24);
        root.cancel();
        assert!(matches!(
            operation.try_check_memory(24),
            Err(vortex_index::VixError::Cancelled)
        ));
        assert!(permit.check_refusal().is_ok());
        drop(permit);
        assert_eq!(pool.state.lock().used, 0);
    }

    #[test]
    fn optional_plist_memory_does_not_hide_an_existing_refusal() {
        let pool = ByteGate::new(32);
        let count = Arc::new(Semaphore::new(1));
        let permit = evaluation_fixture(&pool, &count);
        assert!(permit.reserve_owned(33).is_err());
        assert!(permit.memory.try_check(1).is_err());
        assert!(permit.check_refusal().is_err());
        assert_eq!(pool.state.lock().used, 0);
    }

    /// A lease starts empty and grows to the reader's measured ownership
    /// (high-water: a smaller report never shrinks it). Growth the pool
    /// cannot serve WAITS for a release: a sibling finishing frees the bytes
    /// and the waiter proceeds with its exact charge. Cancellation ends the
    /// wait at once without a refusal; a growth larger than the whole pool
    /// is refused without waiting, and that refusal is sticky.
    #[test]
    fn evaluation_growth_waits_for_releases_and_honours_cancellation() {
        let pool = ByteGate::new(32);
        let count = Arc::new(Semaphore::new(3));
        let first = evaluation_fixture_waiting(&pool, &count, Duration::from_secs(5));
        let second = evaluation_fixture(&pool, &count);
        assert_eq!(pool.state.lock().used, 0, "admission charges nothing");
        first.reserve_owned(8).unwrap();
        second.reserve_owned(20).unwrap();
        assert_eq!(pool.state.lock().used, 28);
        first.reserve_owned(4).unwrap();
        assert_eq!(
            pool.state.lock().used,
            28,
            "a smaller report is not a shrink"
        );
        // growth to 16 (8 more) must wait for `second` to finish
        let waiter = {
            let memory = Arc::clone(&first.memory);
            std::thread::spawn(move || {
                let started = Instant::now();
                let result = memory.check(16, &|| false);
                (result, started.elapsed())
            })
        };
        std::thread::sleep(Duration::from_millis(60));
        assert!(!waiter.is_finished(), "8 more bytes cannot be served yet");
        drop(second);
        let (result, waited) = waiter.join().unwrap();
        result.unwrap();
        assert!(waited >= Duration::from_millis(50), "waited {waited:?}");
        assert_eq!(pool.state.lock().used, 16, "grew to the reported ownership");
        assert!(first.check_refusal().is_ok());

        // a cancelled operation stops waiting at once; that is not a refusal
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        let third = evaluation_fixture_waiting(&pool, &count, Duration::from_secs(30));
        cancelled.store(true, Ordering::Relaxed);
        let started = Instant::now();
        let error = third
            .memory
            .check(20, &|| cancelled.load(Ordering::Relaxed))
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<vortex_index::VixError>(),
            Some(vortex_index::VixError::Cancelled)
        ));
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(
            third.check_refusal().is_ok(),
            "cancellation is not a refusal"
        );
        // more than the whole pool is refused without waiting, and sticks
        let started = Instant::now();
        let refused = third.memory.check(33, &|| false).unwrap_err();
        assert!(refused.is::<EvaluationMemoryExhausted>());
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(third.check_refusal().is_err(), "refusal stays sticky");
        drop(third);
        drop(first);
        assert_eq!(pool.state.lock().used, 0);
    }

    #[test]
    fn group_read_memo_optional_budget_refusal_does_not_poison_required_reads() {
        use vortex_index::VixReadOperation;

        let pool = ByteGate::new(32);
        let count = Arc::new(Semaphore::new(1));
        let permit = evaluation_fixture(&pool, &count);
        let operation =
            ReadOperation::new(Arc::new(FetchStats::default()), None).for_evaluation(&permit);
        assert!(operation.try_check_memory(16).unwrap());
        assert_eq!(pool.state.lock().used, 16);
        assert!(!operation.try_check_memory(33).unwrap());
        assert_eq!(pool.state.lock().used, 16);
        permit.check_refusal().unwrap();
        operation.check_memory(24).unwrap();
        assert_eq!(pool.state.lock().used, 24);
        operation.cancel();
        assert!(matches!(
            operation.try_check_memory(25),
            Err(vortex_index::VixError::Cancelled)
        ));
        assert_eq!(pool.state.lock().used, 24);
        drop(operation);
        drop(permit);
        assert_eq!(pool.state.lock().used, 0);
    }

    #[test]
    fn group_read_memo_declines_without_live_evaluation_or_during_required_growth() {
        use vortex_index::VixReadOperation;

        let root = ReadOperation::new(Arc::new(FetchStats::default()), None);
        assert!(!root.try_check_memory(16).unwrap());
        let pool = ByteGate::new(32);
        let count = Arc::new(Semaphore::new(1));
        let permit = evaluation_fixture(&pool, &count);
        let operation = root.for_evaluation(&permit);
        assert!(operation.try_check_memory(16).unwrap());
        {
            let _required_growth = permit.memory.refusal.lock();
            assert!(!operation.try_check_memory(24).unwrap());
        }
        {
            let _required_growth = permit.memory.bytes.lock();
            assert!(!operation.try_check_memory(24).unwrap());
        }
        assert_eq!(pool.state.lock().used, 16);
        assert!(operation.try_check_memory(24).unwrap());
        assert!(operation.try_check_memory(8).unwrap());
        assert_eq!(pool.state.lock().used, 24, "optional checks cannot shrink");
        drop(permit);
        assert_eq!(pool.state.lock().used, 0);
        assert!(
            !operation.try_check_memory(16).unwrap(),
            "expired owners cannot admit"
        );
        assert_eq!(pool.state.lock().used, 0);
    }

    #[test]
    fn group_read_memo_shared_pool_and_sticky_required_refusal_stay_exact() {
        use vortex_index::VixReadOperation;

        let pool = ByteGate::new(32);
        let count = Arc::new(Semaphore::new(2));
        let first = evaluation_fixture(&pool, &count);
        let second = evaluation_fixture(&pool, &count);
        let operation =
            ReadOperation::new(Arc::new(FetchStats::default()), None).for_evaluation(&first);
        second.reserve_owned(16).unwrap();
        assert!(operation.try_check_memory(8).unwrap());
        assert!(!operation.try_check_memory(17).unwrap());
        assert_eq!(pool.state.lock().used, 24);
        first.check_refusal().unwrap();
        operation.check_memory(16).unwrap();
        assert_eq!(pool.state.lock().used, 32);
        drop(second);
        assert!(operation.try_check_memory(24).unwrap());
        assert!(operation.check_memory(33).is_err());
        assert!(
            operation.try_check_memory(8).is_err(),
            "required refusal stays sticky"
        );
        assert_eq!(pool.state.lock().used, 24);
        drop(first);
        assert_eq!(pool.state.lock().used, 0);
    }

    /// Growth beyond what a full pool releases within the grace period is
    /// refused after the wait: the delta never leaks, the refusal is sticky,
    /// and the permit's bytes go back with their owner.
    #[test]
    fn evaluation_growth_refused_after_wait_is_absolute_and_released_with_its_owner() {
        let pool = ByteGate::new(32);
        let count = Arc::new(Semaphore::new(2));
        let first = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let live = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let first_permit = evaluation_fixture(&pool, &count);
        let live_permit = evaluation_fixture(&pool, &count);
        let delayed_operation = first.for_evaluation(&first_permit);
        first.run_evaluation(&first_permit, || {
            vortex_index::check_read_memory(8).unwrap();
            // Reports are absolute ownership, not a cumulative charge.
            for _ in 0..10 {
                vortex_index::check_read_memory(8).unwrap();
            }
        });
        live.run_evaluation(&live_permit, || vortex_index::check_read_memory(16))
            .unwrap();
        assert_eq!(pool.state.lock().used, 24);
        let worked = std::sync::atomic::AtomicBool::new(false);
        let refused: anyhow::Result<()> = first.run_evaluation(&first_permit, || {
            vortex_index::check_read_memory(17)?;
            worked.store(true, Ordering::Relaxed);
            Ok(())
        });
        assert!(
            refused
                .unwrap_err()
                .chain()
                .any(|cause| cause.is::<EvaluationMemoryExhausted>())
        );
        assert!(!worked.load(Ordering::Relaxed));
        assert_eq!(
            pool.state.lock().used,
            24,
            "refused growth must not leak its delta"
        );
        assert!(
            first_permit.check_refusal().is_err(),
            "Option-returning readers must not hide a refusal"
        );
        first.cancel();
        drop(first_permit);
        assert_eq!(
            pool.state.lock().used,
            16,
            "operation clones cannot own working permits"
        );
        assert_eq!(count.available_permits(), 1);
        assert!(delayed_operation.is_cancelled());
        live.run_evaluation(&live_permit, || vortex_index::check_read_memory(32))
            .unwrap();
        assert_eq!(
            pool.state.lock().used,
            32,
            "another operation remains usable after a refusal"
        );
        drop(live_permit);
        assert_eq!(pool.state.lock().used, 0);
        assert_eq!(count.available_permits(), 2);
    }

    #[test]
    fn oversized_reservations_refuse_before_allocation() {
        for owned in [33, usize::MAX] {
            let pool = ByteGate::new(32);
            let count = Arc::new(Semaphore::new(1));
            let permit = evaluation_fixture(&pool, &count);
            permit.reserve_owned(8).unwrap();
            let started = Instant::now();
            assert!(
                permit
                    .reserve_owned(owned)
                    .unwrap_err()
                    .is::<EvaluationMemoryExhausted>()
            );
            assert!(
                started.elapsed() < Duration::from_millis(50),
                "nothing a release could serve: no wait"
            );
            assert_eq!(pool.state.lock().used, 8);
            drop(permit);
            assert_eq!(pool.state.lock().used, 0);
        }
    }

    #[tokio::test]
    async fn shared_source_binds_operations_before_executor_handoff() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("operation-sharing.vix");
        store
            .put(&path, Bytes::from_static(b"0123456789").into())
            .await
            .unwrap();
        let source = StoreRangeSource::new(store, path, 10, Handle::current());
        let first = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let second = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let first_bound = first.run(|| source.for_current_operation().unwrap());
        let second_bound = second.run(|| source.for_current_operation().unwrap());
        first.cancel();
        assert!(
            first_bound
                .fetch(0..2)
                .await
                .unwrap_err()
                .is::<vortex_index::VixError>()
        );
        assert_eq!(
            second_bound.fetch(2..7).await.unwrap(),
            Bytes::from_static(b"23456")
        );
        assert_eq!(first.stats.bytes.load(Ordering::Relaxed), 0);
        assert_eq!(second.stats.bytes.load(Ordering::Relaxed), 5);
        assert_eq!(second.stats.object_store_bytes.load(Ordering::Relaxed), 5);
        assert_eq!(second.stats.remote_bytes.load(Ordering::Relaxed), 0);
        let file_stats = Arc::new(FetchStats::default());
        let child = second.for_file(Arc::clone(&file_stats));
        assert_eq!(
            child.run(|| source.fetch(0..2)).await.unwrap(),
            Bytes::from_static(b"01")
        );
        assert_eq!(file_stats.bytes.load(Ordering::Relaxed), 2);
        assert_eq!(second.stats.bytes.load(Ordering::Relaxed), 7);
        assert_eq!(second.stats.physical_bytes.load(Ordering::Relaxed), 7);
        second.cancel();
        assert!(child.is_cancelled());
        assert!(source.operation.is_none());
    }

    #[tokio::test]
    async fn batched_ranges_preserve_order_duplicates_and_physical_accounting() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("batch-order.vix");
        store
            .put(&path, Bytes::from_static(b"0123456789").into())
            .await
            .unwrap();
        let source = StoreRangeSource::new(store, path, 10, Handle::current());
        let operation = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let result = operation
            .run(|| source.fetch_many(vec![7..10, 1..3, 1..3, 5..5]))
            .await
            .unwrap();
        assert_eq!(
            result,
            vec![
                Bytes::from_static(b"789"),
                Bytes::from_static(b"12"),
                Bytes::from_static(b"12"),
                Bytes::new()
            ]
        );
        assert_eq!(operation.stats.fetches.load(Ordering::Relaxed), 4);
        assert_eq!(operation.stats.bytes.load(Ordering::Relaxed), 7);
        assert_eq!(operation.stats.physical_fetches.load(Ordering::Relaxed), 1);
        assert_eq!(operation.stats.physical_bytes.load(Ordering::Relaxed), 9);
        let default_gap = object_store::OBJECT_STORE_COALESCE_DEFAULT;
        assert!(
            plan_ranges(&[0..11], 11, 10, default_gap)
                .unwrap_err()
                .is::<FetchBudgetExceeded>()
        );
        let overhead =
            2 * (2 * std::mem::size_of::<Bytes>() + 3 * std::mem::size_of::<Range<u64>>());
        let (physical, bytes) =
            plan_ranges(&[20..22, 0..2], 22, overhead + 4, default_gap).unwrap();
        assert_eq!(physical, vec![0..2, 20..22]);
        assert_eq!(bytes, overhead + 4);
        // with budget to spare the default policy bridges the 18-byte gap
        // into one physical read; a sparse bound narrower than the gap keeps
        // the two windows separate and charges no gap bytes
        let (physical, bytes) =
            plan_ranges(&[20..22, 0..2], 22, overhead + 64, default_gap).unwrap();
        assert_eq!(physical, vec![0..22]);
        assert_eq!(bytes, overhead + 22);
        let (physical, bytes) = plan_ranges(&[20..22, 0..2], 22, overhead + 64, 16).unwrap();
        assert_eq!(physical, vec![0..2, 20..22]);
        assert_eq!(bytes, overhead + 4);
    }

    #[test]
    fn plan_ranges_caps_read_amplification_and_max_coalesced_span() {
        const KIB: u64 = 1024;
        const MIB: u64 = 1024 * 1024;
        let gap_256k = 256 * KIB;
        let budget = 256 * MIB as usize;

        // Sparse 64 KiB slices separated by 192 KiB gaps would amplify reads 2.5x-3.9x:
        // guardrail keeps them separate instead of bridging.
        let sparse: Vec<Range<u64>> = (0..32u64)
            .map(|i| i * 256 * KIB..i * 256 * KIB + 64 * KIB)
            .collect();
        let (physical, _) = plan_ranges(&sparse, 32 * 256 * KIB, budget, gap_256k).unwrap();
        assert_eq!(physical.len(), 32);

        // Small multi-column slice reads (total span <= 256 KiB, gaps <= 64 KiB) still
        // coalesce into one GET to avoid paying extra S3 RTTs for tiny spans.
        let small_sliced = [0..12 * KIB, 44 * KIB..56 * KIB, 88 * KIB..100 * KIB];
        let (physical, _) = plan_ranges(&small_sliced, 256 * KIB, budget, 64 * KIB).unwrap();
        assert_eq!(physical, vec![0..100 * KIB]);

        // Dense 256 KiB slices separated by 200 KiB gap (1.39x <= 1.5x, 712 KiB <= 4 MiB)
        // still coalesce to cut S3 RTTs.
        let dense = [0..256 * KIB, 456 * KIB..712 * KIB];
        let (physical, _) = plan_ranges(&dense, 1024 * KIB, budget, gap_256k).unwrap();
        assert_eq!(physical, vec![0..712 * KIB]);

        // Multi-range snowballing stops at MAX_COALESCED_RANGE_BYTES (4 MiB) so every
        // coalesced GET stays within wave memory bounds.
        let wide: Vec<Range<u64>> = (0..10u64)
            .map(|i| i * 576 * KIB..i * 576 * KIB + 512 * KIB)
            .collect();
        let (physical, _) = plan_ranges(&wide, 10 * 576 * KIB, budget, gap_256k).unwrap();
        assert!(physical.len() >= 2);
        assert!(
            physical
                .iter()
                .all(|r| r.end - r.start <= MAX_COALESCED_RANGE_BYTES)
        );
    }

    #[tokio::test]
    async fn cancelled_byte_wait_does_not_leak_capacity() {
        let gate = ByteGate::new(8);
        let held = gate.acquire(8).await.unwrap();
        let operation = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let owner = operation.owner_guard();
        let wait = async {
            tokio::select! {
                biased;
                _ = operation.cancelled() => Err(cancelled_error()),
                result = gate.acquire(1) => result,
            }
        };
        tokio::pin!(wait);
        assert!(futures::poll!(&mut wait).is_pending());
        drop(owner);
        assert!(wait.await.is_err());
        assert_eq!(gate.state.lock().used, 8);
        assert_eq!(
            gate.state.lock().queued,
            0,
            "a cancelled wait leaves the queue, or every later admission queues"
        );
        drop(held);
        let restored = gate.acquire(8).await.unwrap();
        assert_eq!(restored.bytes, 8);
    }

    /// With an acquirer queued, a newcomer that would fit still waits behind
    /// it: released bytes reach the head of the queue, not the latest arrival.
    #[tokio::test]
    async fn queued_acquirer_is_served_before_a_fitting_newcomer() {
        let gate = ByteGate::new(8);
        let held = gate.acquire(8).await.unwrap();
        let mut head = Box::pin(gate.acquire(6));
        assert!(futures::poll!(&mut head).is_pending());
        drop(held);
        let mut newcomer = Box::pin(gate.acquire(2));
        assert!(
            futures::poll!(&mut newcomer).is_pending(),
            "a newcomer must not overtake the queue"
        );
        let head = head.await.unwrap();
        assert_eq!(head.bytes, 6);
        let newcomer = newcomer.await.unwrap();
        assert_eq!(newcomer.bytes, 2);
        assert_eq!(gate.state.lock().used, 8);
        assert_eq!(gate.state.lock().queued, 0);
    }

    #[tokio::test]
    async fn cancelling_fetch_queued_on_bytes_never_issues_io() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("queued-byte-cancel.vix");
        store
            .put(&path, Bytes::from_static(b"test").into())
            .await
            .unwrap();
        let source = StoreRangeSource::new(store, path, 4, Handle::current());
        let held = SCAN_FETCH_BYTES
            .acquire(SCAN_FETCH_BYTES.limit)
            .await
            .unwrap();
        let operation = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let future = operation.run(|| source.fetch(0..4));
        tokio::task::yield_now().await;
        operation.cancel();
        let error = tokio::time::timeout(Duration::from_secs(5), future)
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.is::<vortex_index::VixError>());
        assert_eq!(operation.stats.physical_fetches.load(Ordering::Relaxed), 0);
        drop(held);
        let live = ReadOperation::new(Arc::new(FetchStats::default()), None);
        assert_eq!(
            live.run(|| source.fetch(0..4)).await.unwrap(),
            Bytes::from_static(b"test")
        );
    }

    /// Index point reads and DataFusion scans hold separate fetch gates: a
    /// scan batch proceeds while the search gate is full.
    #[tokio::test]
    async fn search_and_scan_fetches_hold_separate_byte_gates() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("separate-gates.vix");
        store
            .put(&path, Bytes::from_static(b"test").into())
            .await
            .unwrap();
        let source = StoreRangeSource::new(store, path, 4, Handle::current());
        let held = SEARCH_FETCH_BYTES
            .acquire(SEARCH_FETCH_BYTES.limit)
            .await
            .unwrap();
        let operation = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let bytes =
            tokio::time::timeout(Duration::from_secs(5), operation.run(|| source.fetch(0..4)))
                .await
                .expect("a scan fetch must not queue behind the search gate")
                .unwrap();
        assert_eq!(bytes, Bytes::from_static(b"test"));
        drop(held);
    }

    async fn stalled_s3_source() -> (
        StoreRangeSource,
        tokio::sync::oneshot::Receiver<()>,
        tokio::task::JoinHandle<usize>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (started, ready) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            loop {
                let mut byte = [0];
                socket.read_exact(&mut byte).await.unwrap();
                request.push(byte[0]);
                if request.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            socket.write_all(
                b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 0-3/4\r\nETag: \"stalled\"\r\nLast-Modified: Sat, 05 Sep 2026 00:00:00 GMT\r\n\r\n"
            ).await.unwrap();
            started.send(()).unwrap();
            // No response body: a cancelled read must close its actual socket,
            // not merely stop waiting on a detached range task.
            let mut byte = [0];
            match tokio::time::timeout(Duration::from_secs(5), socket.read(&mut byte))
                .await
                .expect("cancelled range left its connection active")
            {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => 0,
                Err(error) => panic!("reading cancelled backend socket: {error}"),
            }
        });
        let store = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("vix-cancellation-test")
            .with_region("us-east-1")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_skip_signature(true)
            .with_allow_http(true)
            .with_endpoint(endpoint)
            .build()
            .unwrap();
        (
            StoreRangeSource::new(
                Arc::new(store),
                Path::from("stalled.vix"),
                4,
                Handle::current(),
            ),
            ready,
            server,
        )
    }

    #[tokio::test]
    async fn cancelling_active_operation_closes_backend_io() {
        let (source, ready, server) = stalled_s3_source().await;
        let operation = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let future = operation.run(|| source.fetch(0..4));
        tokio::time::timeout(Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap();
        operation.cancel();
        assert!(future.await.unwrap_err().is::<vortex_index::VixError>());
        assert_eq!(server.await.unwrap(), 0);
        assert_eq!(operation.stats.fetches.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn dropping_receiver_closes_backend_io_without_cancelling_other_reads() {
        let (source, ready, server) = stalled_s3_source().await;
        let operation = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let future = operation.run(|| source.fetch(0..4));
        tokio::time::timeout(Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap();
        drop(future);
        assert_eq!(server.await.unwrap(), 0);
        assert!(!operation.is_cancelled());
    }

    /// Regression for blocking-pool starvation: synchronous readers
    /// (per-file bloom probes) held every blocking thread, each parked on a
    /// fetch. The fetches that held the whole byte gate had queued their
    /// local block reads on that same pool, behind more readers; the fetch
    /// timeout abandoned them, but the queued reads kept the gate's bytes.
    /// The threads the timeout freed went to the next readers, which then
    /// waited on a gate nothing could release.
    ///
    /// The same shape, small: more readers than blocking threads, a byte
    /// gate that admits fewer fetches than there are threads, every fetch a
    /// block-cache hit (one local read on the blocking pool). Readers may
    /// fail - they outnumber the pool - but each one returns, the gate is
    /// empty afterwards and the pool takes new work.
    #[test]
    fn blocking_readers_outnumbering_their_pool_do_not_wedge_it() {
        use infra::cache::file_data::block::{BlockCache, FetchFuture, Fetched, Outcome};

        const POOL: usize = 4;
        const READERS: usize = 16;
        const ADMITTED: usize = 2;
        const BLOCK: u64 = 64 * 1024;
        const RANGE: Range<u64> = 0..1024;
        const KEY: &str = "files/o/logs/s/2026/11/20/12/wedge.vix";
        let fetch_timeout = Duration::from_millis(250);

        let dir = tempfile::tempdir().unwrap();
        let object = Bytes::from(vec![7u8; BLOCK as usize]);
        let remote: Arc<dyn Fn(Range<u64>) -> FetchFuture + Send + Sync> = {
            let object = object.clone();
            Arc::new(move |range: Range<u64>| {
                let object = object.clone();
                async move {
                    let end = range.end.min(object.len() as u64);
                    Ok(Fetched {
                        bytes: object.slice(range.start as usize..end as usize),
                        object_size: object.len() as u64,
                    })
                }
                .boxed()
            })
        };
        // The cache's fill writers hold blocking threads for its lifetime;
        // they live on their own runtime, off the pool under test.
        let writers = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let blocks = writers.block_on(async {
            let blocks = BlockCache::new(
                dir.path().to_path_buf(),
                BLOCK,
                1 << 30,
                BLOCK,
                "lru",
                1,
                1 << 20,
            );
            blocks
                .read_through(KEY, RANGE, None, remote.as_ref())
                .await
                .unwrap();
            for _ in 0..1000 {
                if blocks.pending_fill_bytes() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let warm = blocks
                .read_through(KEY, RANGE, None, remote.as_ref())
                .await
                .unwrap();
            assert_eq!(warm.outcome, Outcome::Hit, "the fill did not land");
            blocks
        });
        let backend = Backend::Blocks {
            blocks,
            key: KEY.to_string(),
            remote,
        };
        let (_, cost) = plan_ranges(&[RANGE], BLOCK, usize::MAX, 0).unwrap();
        let gate: &'static Arc<ByteGate> = Box::leak(Box::new(ByteGate::new(ADMITTED * cost)));

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(POOL)
            .enable_all()
            .build()
            .unwrap();
        let returned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let verdict = runtime.block_on(async {
            let handle = Handle::current();
            let readers: Vec<_> = (0..READERS)
                .map(|_| {
                    let (handle, backend) = (handle.clone(), backend.clone());
                    let returned = Arc::clone(&returned);
                    tokio::task::spawn_blocking(move || {
                        let read = futures::executor::block_on(spawn_ranges(
                            &handle,
                            "search",
                            gate,
                            None,
                            backend,
                            BLOCK,
                            vec![RANGE],
                            0,
                            Some(fetch_timeout),
                        ));
                        returned.fetch_add(1, Ordering::Relaxed);
                        read
                    })
                })
                .collect();
            // 80 fetch timeouts: far beyond any schedule that still moves.
            let Ok(reads) =
                tokio::time::timeout(Duration::from_secs(20), futures::future::join_all(readers))
                    .await
            else {
                let state = gate.state.lock();
                return Err(format!(
                    "{} of {READERS} readers returned; the byte gate holds {} of {} bytes with \
                     {} fetches queued on it",
                    returned.load(Ordering::Relaxed),
                    state.used,
                    gate.limit,
                    state.queued
                ));
            };
            for read in reads {
                if let Ok(bytes) = read.expect("a reader panicked") {
                    assert_eq!(bytes, vec![object.slice(0..RANGE.end as usize)]);
                }
            }
            // A read that had started when its fetch timed out keeps its
            // admission until the read itself returns.
            for _ in 0..1000 {
                if gate.state.lock().used == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let (used, queued) = {
                let state = gate.state.lock();
                (state.used, state.queued)
            };
            if used != 0 || queued != 0 {
                return Err(format!(
                    "every reader returned, yet the byte gate holds {used} bytes with {queued} \
                     fetches queued on it"
                ));
            }
            tokio::time::timeout(Duration::from_secs(5), tokio::task::spawn_blocking(|| ()))
                .await
                .map_err(|_| "the blocking pool takes no new work".to_string())?
                .map_err(|error| error.to_string())
        });
        // Not `drop`: a runtime waits for its blocking tasks, wedged ones too.
        runtime.shutdown_background();
        writers.shutdown_background();
        if let Err(wedged) = verdict {
            panic!("the blocking pool wedged: {wedged}");
        }
    }

    /// A fetch without an operation (a plan-time probe) has no cancellation
    /// to end its wait on a gate that stopped admitting; the fetch timeout
    /// does, and the abandoned wait leaves the queue.
    #[tokio::test]
    async fn a_fetch_waiting_on_a_stuck_gate_fails_after_the_fetch_timeout() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let location = Path::from("stuck-gate.vix");
        store
            .put(&location, Bytes::from_static(b"test").into())
            .await
            .unwrap();
        let backend = Backend::Store { store, location };
        let gate: &'static Arc<ByteGate> = Box::leak(Box::new(ByteGate::new(1024)));
        let fetch = |timeout| {
            spawn_ranges(
                &Handle::current(),
                "search",
                gate,
                None,
                backend.clone(),
                4,
                vec![0..4],
                0,
                timeout,
            )
        };
        let held = gate.acquire(gate.limit).await.unwrap();
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            fetch(Some(Duration::from_millis(50))),
        )
        .await
        .expect("the wait is bounded by the fetch timeout")
        .unwrap_err();
        assert!(
            error.to_string().contains("ZO_VIX_FETCH_MAX_BYTES"),
            "{error:#}"
        );
        assert_eq!(gate.state.lock().queued, 0);
        // without a timeout the same fetch waits for the release
        let mut unbounded = fetch(None);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(futures::poll!(&mut unbounded).is_pending());
        drop(held);
        assert_eq!(unbounded.await.unwrap(), vec![Bytes::from_static(b"test")]);
        assert_eq!(gate.state.lock().used, 0);
    }

    /// Probes park blocking threads on fetches whose local reads need
    /// threads of the same pool. However many are asked for, at most the
    /// probe limit hold a thread, so the pool keeps serving other work.
    #[test]
    fn probes_beyond_their_limit_wait_outside_the_blocking_pool() {
        const POOL: usize = 4;
        const LIMIT: usize = 2;
        const PROBES: usize = 16;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(POOL)
            .enable_all()
            .build()
            .unwrap();
        let slots = Arc::new(Semaphore::new(LIMIT));
        let running = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (release, parked) = std::sync::mpsc::channel::<()>();
        let parked = Arc::new(Mutex::new(parked));
        runtime.block_on(async {
            let probes: Vec<_> = (0..PROBES)
                .map(|_| {
                    let (slots, running, peak, parked) = (
                        Arc::clone(&slots),
                        Arc::clone(&running),
                        Arc::clone(&peak),
                        Arc::clone(&parked),
                    );
                    tokio::spawn(async move {
                        run_probe_on(&slots, None, move || {
                            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(now, Ordering::SeqCst);
                            // parked like a probe waiting for its fetch
                            parked.lock().recv().unwrap();
                            running.fetch_sub(1, Ordering::SeqCst);
                        })
                        .await
                    })
                })
                .collect();
            while running.load(Ordering::SeqCst) < LIMIT {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // every admitted probe is parked: the pool still runs a read
            tokio::time::timeout(Duration::from_secs(5), tokio::task::spawn_blocking(|| ()))
                .await
                .expect("probes left no blocking thread for other work")
                .unwrap();
            for _ in 0..PROBES {
                release.send(()).unwrap();
            }
            for probe in probes {
                probe.await.unwrap().unwrap();
            }
        });
        assert_eq!(peak.load(Ordering::SeqCst), LIMIT);
        assert_eq!(slots.available_permits(), LIMIT);
    }

    /// A probe abandoned at its deadline never runs if it had not started -
    /// neither one waiting for a slot nor one queued for a thread - and its
    /// slot is free at once; one that had started keeps its slot until it
    /// returns.
    #[test]
    fn an_abandoned_probe_never_starts_and_frees_its_slot_at_once() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let slots = Arc::new(Semaphore::new(2));
            let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let deadline = || Some(tokio::time::Instant::now() + Duration::from_millis(200));
            let count = |ran: &Arc<std::sync::atomic::AtomicUsize>| {
                let ran = Arc::clone(ran);
                move || {
                    ran.fetch_add(1, Ordering::SeqCst);
                }
            };
            // holds the only blocking thread, and a slot, past its deadline
            let (started, ready) = std::sync::mpsc::channel();
            let (release, parked) = std::sync::mpsc::channel::<()>();
            let running = run_probe_on(&slots, deadline(), move || {
                started.send(()).unwrap();
                parked.recv().unwrap();
            });
            // queued for the thread with the second slot
            let queued = run_probe_on(&slots, deadline(), count(&ran));
            // waits for a slot
            let waiting = run_probe_on(&slots, deadline(), count(&ran));
            let (running, queued, waiting) = tokio::join!(running, queued, waiting);
            assert!(matches!(running, Err(ProbeError::Deadline)));
            assert!(matches!(queued, Err(ProbeError::Deadline)));
            assert!(matches!(waiting, Err(ProbeError::Deadline)));
            ready.recv().unwrap();
            assert_eq!(
                slots.available_permits(),
                1,
                "the running probe keeps its slot, the queued one gave its back"
            );
            release.send(()).unwrap();
            // the freed thread reaches the abandoned probe and skips it
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert_eq!(ran.load(Ordering::SeqCst), 0);
            for _ in 0..1000 {
                if slots.available_permits() == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(slots.available_permits(), 2);
        });
    }

    #[tokio::test]
    async fn deadline_and_nested_scopes_restore_operation() {
        let outer = ReadOperation::new(Arc::new(FetchStats::default()), None);
        let inner = ReadOperation::new(Arc::new(FetchStats::default()), Some(Instant::now()));
        outer.run(|| {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                inner.run(|| panic!("unwind"))
            }));
            assert!(Arc::ptr_eq(&current_operation().unwrap(), &outer));
        });
        assert!(current_operation().is_none());
        inner.cancelled().await;
        assert!(inner.is_cancelled());
        assert!(!outer.is_cancelled());
    }

    #[test]
    fn decode_gate_bounds_concurrency_and_honors_cancellation() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        let gate = DecodeGate::new(2);
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        std::thread::scope(|s| {
            for _ in 0..12 {
                let gate = Arc::clone(&gate);
                let active = Arc::clone(&active);
                let peak = Arc::clone(&peak);
                s.spawn(move || {
                    let _permit = gate.acquire(&|| false).unwrap();
                    let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(cur, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(5));
                    active.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        assert!(peak.load(Ordering::SeqCst) <= 2);
        assert!(peak.load(Ordering::SeqCst) >= 1);
        assert_eq!(*gate.used.lock(), 0);

        // Cancellation unblocks a waiting acquirer without leaking a permit.
        let p1 = gate.acquire(&|| false).unwrap();
        let p2 = gate.acquire(&|| false).unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));
        let c_flag = Arc::clone(&cancelled);
        let gate_waiter = Arc::clone(&gate);
        let waiter = std::thread::spawn(move || {
            gate_waiter.acquire(&|| c_flag.load(Ordering::SeqCst))
        });
        std::thread::sleep(Duration::from_millis(15));
        cancelled.store(true, Ordering::SeqCst);
        let res = waiter.join().unwrap();
        assert!(matches!(res, Err(vortex_index::VixError::Cancelled)));
        drop(p1);
        drop(p2);
        assert_eq!(*gate.used.lock(), 0);
    }
}
