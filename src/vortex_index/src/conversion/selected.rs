// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <http://www.gnu.org/licenses/>.

//! Decode several chunks of a row-selected scan at once.
//!
//! One selected row costs the decode of its whole stored chunk, and the
//! serial loop decodes the touched chunks one after another on the thread
//! that pulls the scan. Here that thread still pulls the scan and makes
//! every callback, in scan order, but offers each chunk to the shared CPU
//! leaf pool and keeps a bounded number of them in flight.
//!
//! A chunk is decoded by the same function as in the serial loop, on a
//! worker or on the scan's own thread, so the batches are the same. The
//! leaves of [`super::convert_chunks_ordered`] are not used: they skip the
//! prefix decode and the view detach of a selected batch, and admit a zstd
//! frame at a proven worst case of about thirteen times its decoded size.

use std::{
    collections::VecDeque,
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::{Arc, OnceLock},
    time::Instant,
};

use arrow::record_batch::RecordBatch;
use parking_lot::{Condvar, Mutex};
use vortex::{
    array::ArrayRef,
    encodings::{fsst::FSST, zstd::Zstd},
    error::VortexResult,
};

use super::{Credit, ScanCpuBudget, nanos, zstd_parts, zstd_uncompressed};
use crate::{Result, VixError, source::VixReadOperation};

/// Bytes admitted per chunk in flight, on average over a budget. A chunk of
/// the default 16 MiB docs chunk budget is admitted for about 26 MiB (see
/// [`chunk_bytes`]); a larger one takes the room of several, or is decoded
/// serially when it exceeds the whole budget.
pub(crate) const CHUNK_ALLOWANCE_BYTES: usize = 32 * 1024 * 1024;

const MAX_TREE_DEPTH: usize = 64;
const MAX_TREE_NODES: usize = 4096;

/// The serial conversion of one chunk, callable from any thread.
pub(crate) type Decode = Arc<dyn Fn(ArrayRef) -> Result<RecordBatch> + Send + Sync>;

pub(super) fn allowance(chunks: NonZeroUsize) -> NonZeroUsize {
    NonZeroUsize::new(chunks.get().saturating_mul(CHUNK_ALLOWANCE_BYTES)).unwrap_or(chunks)
}

/// Admission over every row-selected scan of the process: one chunk in
/// flight per CPU leaf worker.
fn process_budget() -> Result<&'static Arc<ScanCpuBudget>> {
    static BUDGET: OnceLock<Arc<ScanCpuBudget>> = OnceLock::new();
    if let Some(budget) = BUDGET.get() {
        return Ok(budget);
    }
    let workers = NonZeroUsize::new(crate::cpu_executor::shared_cpu_thread_count()?)
        .unwrap_or(NonZeroUsize::MIN);
    Ok(BUDGET.get_or_init(|| Arc::new(ScanCpuBudget::for_selected_chunks(workers))))
}

/// What a chunk can hold from its admission until its batch is delivered:
/// its encoded buffers; every zstd frame decoded whole, with a view per
/// stored value; the copy the export makes of the selected values when they
/// fill less than half of a frame (otherwise the batch keeps the frame); the
/// expansion bound of FSST codes; and one canonical value of at most 16
/// bytes per row of every node. `None` when the tree gives no estimate.
fn chunk_bytes(array: &ArrayRef) -> Option<usize> {
    fn decoded(array: &ArrayRef, depth: usize, nodes: &mut usize) -> Option<usize> {
        *nodes += 1;
        if depth > MAX_TREE_DEPTH || *nodes > MAX_TREE_NODES {
            return None;
        }
        let mut bytes = array.len().checked_mul(16)?;
        if array.is::<Zstd>() {
            let parts = zstd_parts(array);
            let raw = zstd_uncompressed(&parts)?;
            bytes = bytes
                .checked_add(raw)?
                .checked_add(raw / 2)?
                .checked_add(parts.n_rows.checked_mul(16)?)?;
        } else if let Some(fsst) = array.as_opt::<FSST>() {
            bytes = bytes.checked_add(fsst.codes_bytes().len().checked_mul(8)?)?;
        }
        for child in array.slots().iter().flatten() {
            bytes = bytes.checked_add(decoded(child, depth + 1, nodes)?)?;
        }
        Some(bytes)
    }
    decoded(array, 0, &mut 0)?.checked_add(usize::try_from(array.nbytes()).ok()?)
}

struct Work {
    array: ArrayRef,
    operation: Arc<dyn VixReadOperation>,
    decode: Decode,
}

enum State {
    /// Not started: the first of a worker and the scan's thread to take it
    /// decodes it.
    Queued(Work),
    /// On a worker, for the length of one chunk.
    Running,
    /// A worker's result, or the panic of its decode.
    Done(std::thread::Result<Result<RecordBatch>>),
    Taken,
}

struct Slot {
    state: Mutex<State>,
    done: Condvar,
}

impl Slot {
    /// The worker side. A chunk the scan's thread took first is left alone.
    fn run(&self, budget: &ScanCpuBudget, offered: Instant) {
        let work = {
            let mut state = self.state.lock();
            match std::mem::replace(&mut *state, State::Running) {
                State::Queued(work) => work,
                other => {
                    *state = other;
                    return;
                }
            }
        };
        budget.state.lock().metrics.queue_wait_ns += nanos(offered);
        let start = Instant::now();
        // The chunk, the operation and the decoder are released before the
        // result is published, also when the decode unwinds.
        let result = catch_unwind(AssertUnwindSafe(move || {
            let Work {
                array,
                operation,
                decode,
            } = work;
            if operation.is_cancelled() {
                return Err(VixError::Cancelled);
            }
            // The decode checks the cancellation of the thread's operation.
            crate::with_read_operation(operation, || decode(array))
        }));
        {
            let mut state = budget.state.lock();
            state.metrics.completed += 1;
            state.metrics.conversion_wall_ns += nanos(start);
        }
        *self.state.lock() = State::Done(result);
        self.done.notify_all();
    }

    /// The scan thread's side: the batch of a worker that started the chunk,
    /// or the decode right here when none did. A worker's panic resumes here.
    fn take(&self, budget: &ScanCpuBudget) -> Result<RecordBatch> {
        let mut state = self.state.lock();
        loop {
            match std::mem::replace(&mut *state, State::Taken) {
                State::Queued(work) => {
                    drop(state);
                    budget.fallback();
                    // As the serial loop: no decode starts after a cancel.
                    if work.operation.is_cancelled() {
                        return Err(VixError::Cancelled);
                    }
                    return (work.decode)(work.array);
                }
                State::Running => {
                    *state = State::Running;
                    self.done.wait(&mut state);
                }
                State::Done(Ok(result)) => return result,
                State::Done(Err(panic)) => {
                    drop(state);
                    resume_unwind(panic)
                }
                State::Taken => unreachable!("a chunk is taken once"),
            }
        }
    }

    /// Take back a chunk no worker has started, so that none starts it.
    fn revoke(&self) {
        let mut state = self.state.lock();
        if matches!(*state, State::Queued(_)) {
            let work = std::mem::replace(&mut *state, State::Taken);
            drop(state);
            drop(work);
        }
    }

    /// Wait for a worker that is on the chunk and discard what it made.
    fn discard(&self) {
        let mut state = self.state.lock();
        while matches!(*state, State::Running) {
            self.done.wait(&mut state);
        }
        let result = std::mem::replace(&mut *state, State::Taken);
        drop(state);
        drop(result);
    }
}

/// Held from a chunk's admission until its result is taken or discarded. The
/// operation's reservation is returned before the credits.
struct Charge {
    _owner: Box<dyn Send + Sync>,
    _process: Credit,
    _scan: Credit,
}

struct InFlight {
    slot: Arc<Slot>,
    charge: Charge,
}

struct Pending {
    chunks: VecDeque<InFlight>,
    budget: Arc<ScanCpuBudget>,
    operation: Arc<dyn VixReadOperation>,
}

impl Pending {
    /// Admit `array` against the scan, the process and the operation's
    /// memory, delivering earlier chunks while they are what takes the room.
    /// `None`: the chunk is not admitted and is decoded serially.
    fn admit(
        &mut self,
        array: &ArrayRef,
        process: &Arc<ScanCpuBudget>,
        on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<Option<Charge>> {
        let Some(bytes) = chunk_bytes(array) else {
            return Ok(None);
        };
        loop {
            if self.chunks.len() < self.budget.max_in_flight.get()
                && let Some(process) = process.acquire(bytes)
                && let Some(scan) = self.budget.acquire(bytes)
            {
                // A refusal of the operation's memory pool is a declined
                // admission, not a failure: the serial loop decodes without
                // this charge.
                return Ok(self
                    .operation
                    .reserve_conversion(bytes)
                    .ok()
                    .map(|owner| Charge {
                        _owner: owner,
                        _process: process,
                        _scan: scan,
                    }));
            }
            if self.chunks.is_empty() {
                return Ok(None);
            }
            self.deliver(on_batch)?;
        }
    }

    /// Offer an admitted chunk to the pool without waiting for it. A chunk
    /// the full queue did not accept stays with the scan's thread.
    fn offer(&mut self, array: ArrayRef, charge: Charge, decode: &Decode) -> Result<()> {
        let slot = Arc::new(Slot {
            state: Mutex::new(State::Queued(Work {
                array,
                operation: self.operation.clone(),
                decode: decode.clone(),
            })),
            done: Condvar::new(),
        });
        self.chunks.push_back(InFlight {
            slot: slot.clone(),
            charge,
        });
        let budget = self.budget.clone();
        let offered = Instant::now();
        if crate::cpu_executor::try_submit_conversion(Box::new(move || slot.run(&budget, offered)))?
        {
            self.budget.state.lock().metrics.submitted += 1;
        }
        Ok(())
    }

    fn deliver(&mut self, on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>) -> Result<()> {
        let InFlight { slot, charge } = self.chunks.pop_front().expect("pending chunk");
        let result = slot.take(&self.budget);
        // As in the serial loop, the batch is handed over without a charge:
        // the receiver charges what it keeps.
        drop(charge);
        if self.operation.is_cancelled() {
            return Err(VixError::Cancelled);
        }
        let batch = result?;
        struct CallbackTimer<'a>(&'a ScanCpuBudget, Instant);
        impl Drop for CallbackTimer<'_> {
            fn drop(&mut self) {
                self.0.state.lock().metrics.callback_wall_ns += nanos(self.1);
            }
        }
        let _timer = CallbackTimer(&self.budget, Instant::now());
        on_batch(batch)
    }

    fn flush(&mut self, on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>) -> Result<()> {
        while !self.chunks.is_empty() {
            self.deliver(on_batch)?;
        }
        Ok(())
    }
}

impl Drop for Pending {
    /// Also after an error, a panic or a cancellation: no chunk starts any
    /// more, and the scan returns only when no worker is on one of its
    /// chunks, with every charge released.
    fn drop(&mut self) {
        for chunk in &self.chunks {
            chunk.slot.revoke();
        }
        for chunk in self.chunks.drain(..) {
            chunk.slot.discard();
        }
    }
}

/// Decode the chunks of a row-selected scan with up to the scan budget's
/// count in flight, calling `on_batch` on this thread in scan order with the
/// batches of `decode`, as the serial loop does. A chunk that is not
/// admitted is decoded here once the earlier ones are delivered.
pub(crate) fn decode_chunks_ordered<I>(
    chunks: I,
    operation: Arc<dyn VixReadOperation>,
    budget: Arc<ScanCpuBudget>,
    decode: Decode,
    on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
) -> Result<()>
where
    I: Iterator<Item = VortexResult<ArrayRef>>,
{
    decode_chunks_within(
        chunks,
        operation,
        budget,
        process_budget()?,
        decode,
        on_batch,
    )
}

fn decode_chunks_within<I>(
    chunks: I,
    operation: Arc<dyn VixReadOperation>,
    budget: Arc<ScanCpuBudget>,
    process: &Arc<ScanCpuBudget>,
    decode: Decode,
    on_batch: &mut dyn FnMut(RecordBatch) -> Result<()>,
) -> Result<()>
where
    I: Iterator<Item = VortexResult<ArrayRef>>,
{
    let mut pending = Pending {
        chunks: VecDeque::new(),
        budget: budget.clone(),
        operation: operation.clone(),
    };
    for array in chunks {
        let array = match array {
            Ok(array) => array,
            Err(error) => {
                // The serial loop has emitted every earlier chunk by now.
                pending.flush(on_batch)?;
                return Err(error.into());
            }
        };
        if operation.is_cancelled() {
            return Err(VixError::Cancelled);
        }
        match pending.admit(&array, process, on_batch)? {
            Some(charge) => pending.offer(array, charge, &decode)?,
            None => {
                pending.flush(on_batch)?;
                budget.fallback();
                if operation.is_cancelled() {
                    return Err(VixError::Cancelled);
                }
                on_batch(decode(array)?)?;
            }
        }
        if operation.is_cancelled() {
            return Err(VixError::Cancelled);
        }
    }
    pending.flush(on_batch)
}

#[cfg(test)]
mod tests;
