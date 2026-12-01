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

//! The heap profiler's pressure trigger runs on the node memory sampler. It
//! must cost that path no allocation while no report is due; this binary
//! counts the calling thread's allocations to hold it to that.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    time::{Duration, Instant},
};

use config::heap_profile::{PressureLevel, PressureTrigger};

thread_local! {
    /// `const` and without a destructor: reading it never allocates.
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

struct CountingAllocator;

fn count() {
    let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count();
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count();
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn allocations() -> u64 {
    ALLOCATIONS.with(Cell::get)
}

#[test]
fn the_sampling_path_does_not_allocate() {
    const GIB: usize = 1024 * 1024 * 1024;
    const CALLS: u32 = 1_000_000;
    // sample querier thresholds: 16 GiB limit, breaker ratio 90
    let breaker = 16 * GIB / 100 * 90;
    let low = config::search_admission::low_watermark(16 * GIB, 90);
    let mut trigger = PressureTrigger::new(low, breaker, Duration::from_secs(30));

    // the counter sees this thread's allocations
    let before = allocations();
    drop(std::hint::black_box(vec![0u8; 64]));
    assert!(allocations() > before);

    // below both thresholds: the state of a healthy node
    let before = allocations();
    let started = Instant::now();
    for step in 0..CALLS {
        trigger.sample(std::hint::black_box(6 * GIB + step as usize));
    }
    let below = started.elapsed();
    assert_eq!(allocations(), before, "sampling below the thresholds");

    // the two reports of a node that climbs past both thresholds: the
    // decision itself allocates nothing either
    let now = Instant::now();
    let before = allocations();
    let first = trigger.observe(low + 1, now);
    let second = trigger.observe(breaker + 1, now);
    assert_eq!(allocations(), before, "deciding to report");
    assert_eq!(
        first.map(|event| event.level),
        Some(PressureLevel::AdmissionLowWatermark)
    );
    assert_eq!(
        second.map(|event| event.level),
        Some(PressureLevel::CircuitBreaker)
    );

    // above both thresholds and already reported: a node under pressure
    let before = allocations();
    let started = Instant::now();
    for step in 0..CALLS {
        trigger.sample(std::hint::black_box(breaker + 1 + step as usize));
    }
    let above = started.elapsed();
    assert_eq!(allocations(), before, "sampling above reported thresholds");

    // hovering inside the rate-limit interval: crossings without a report
    let before = allocations();
    let started = Instant::now();
    for step in 0..CALLS {
        let bytes = if step % 2 == 0 { low + 1 } else { low - 1 };
        trigger.sample(std::hint::black_box(bytes));
    }
    let hovering = started.elapsed();
    assert_eq!(allocations(), before, "hovering inside the interval");

    println!(
        "PressureTrigger::sample, {CALLS} calls each, 0 allocations: below thresholds {:.1} ns/call, \
         above (reported) {:.1} ns/call, hovering (rate-limited) {:.1} ns/call",
        below.as_nanos() as f64 / CALLS as f64,
        above.as_nanos() as f64 / CALLS as f64,
        hovering.as_nanos() as f64 / CALLS as f64,
    );
}
