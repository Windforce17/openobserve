// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! What it costs to read the selected rows of a core file.
//!
//! ```text
//! cargo run -p vortex_index --release --example source_read_probe -- \
//!     --file a.vix --file b.vix --column user_id --needle <value> \
//!     --ts-start <micros> --ts-end <micros> --limit 500 --order asc
//! ```
//!
//! For every file the probe does what a search does for a lone string
//! equality that the docs columns answer:
//!
//! 1. the index phase: [`VixDocs::eq_string_top_n`] yields the `limit` best `(_timestamp, row)`
//!    candidates of the file;
//! 2. optionally (`--merge`) the cut a follower applies across its files: only the `limit` best
//!    candidates of all files given keep their rows;
//! 3. the fetch phase: a fresh ranged open and [`VixDocs::scan_docs_selection_opts`] with the row
//!    selection, the projection and the time filter of the scan, the call `scan_core_docs` makes
//!    for a selected file.
//!
//! The file is read through a [`VixRangeSource`] that counts every fetch
//! that reaches it and can delay each by a fixed time (`--delay-ms`, 40 and
//! 100 stand for S3). The delay is awaited on a runtime, so fetches issued
//! together overlap: wall time under the delay tells serial from concurrent.
//!
//! `--decode-threads N` passes N as the scan's decode threads: the engine
//! passes 0 for a selected scan and `ZO_VIX_SCAN_DECODE_THREADS` for a full one.
//!
//! `--parallel K` is a prototype, not an engine path: the selected rows are
//! cut into K runs and K scans of the same reader run on K threads.
//!
//! `--decode-chunks K` runs the fetch as the engine does, under a read
//! operation that owns the IO payloads and, for K >= 2, brings the admission
//! for decoding K selected chunks at once (`ZO_VIX_SELECTION_DECODE_CHUNKS`);
//! K = 1 is the serial loop. The bytes the operation is asked to own are
//! reported next to the resident memory of the process.
//!
//! `--scans M` runs M such fetches at once, each on its own thread with its
//! own open, cycling over the files given. `--pool-threads P` sizes the
//! shared CPU leaf pool (a querier uses its CPU count less two).
//!
//! `--full-scan` scans the projection without a row selection and
//! `--newest N` reads the N newest rows in `_timestamp` descending order,
//! instead of the selected rows.
//!
//! Only counts, sizes, offsets and timings are printed, never row contents.

use std::{
    fs::File,
    num::NonZeroUsize,
    ops::Range,
    os::unix::fs::FileExt,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use arrow::array::{Array, RecordBatch, StringViewArray};
use bytes::Bytes;
use futures::future::BoxFuture;
use vortex::scan::selection::Selection;
use vortex_index::{
    BoundValue, ColumnBound, NativeScanOptions, ScanCpuBudget, ScanCpuBudgetSnapshot, VixDocs,
    VixRangeSource, VixReadOperation,
};

/// Match the server global allocator: resident memory and the cost of
/// allocating a decoded chunk on several threads depend on it.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// One fetch that reached the source.
#[derive(Clone, Copy)]
struct FetchEvent {
    offset: u64,
    len: u64,
    /// Nanoseconds since the source was created.
    issued: u64,
    done: u64,
}

#[derive(Default)]
struct FetchLog {
    in_flight: AtomicU64,
    max_in_flight: AtomicU64,
    events: Mutex<Vec<FetchEvent>>,
}

/// A local file as a range source that counts and delays its fetches.
struct CountingSource {
    file: Arc<File>,
    len: u64,
    delay: Duration,
    /// Return bytes that start at an odd address, as a slice of a cache
    /// block does, so a consumer that needs aligned buffers has to copy.
    misalign: bool,
    handle: tokio::runtime::Handle,
    epoch: Instant,
    log: Arc<FetchLog>,
}

impl CountingSource {
    fn open(
        path: &str,
        delay: Duration,
        misalign: bool,
        handle: tokio::runtime::Handle,
    ) -> anyhow::Result<Arc<Self>> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Ok(Arc::new(Self {
            file: Arc::new(file),
            len,
            delay,
            misalign,
            handle,
            epoch: Instant::now(),
            log: Arc::new(FetchLog::default()),
        }))
    }

    fn events(&self) -> Vec<FetchEvent> {
        self.log.events.lock().expect("fetch log").clone()
    }

    fn reset(&self) {
        self.log.events.lock().expect("fetch log").clear();
        self.log.max_in_flight.store(0, Ordering::Relaxed);
    }
}

impl VixRangeSource for CountingSource {
    fn len(&self) -> u64 {
        self.len
    }

    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let file = Arc::clone(&self.file);
        let log = Arc::clone(&self.log);
        let delay = self.delay;
        let misalign = self.misalign;
        let epoch = self.epoch;
        let issued = epoch.elapsed().as_nanos() as u64;
        let now = log.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        log.max_in_flight.fetch_max(now, Ordering::Relaxed);
        // Started when it is issued, not when it is first polled: fetches
        // issued together wait for their delay together.
        let task = self.handle.spawn(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let len = (range.end - range.start) as usize;
            let offset = range.start;
            let read = tokio::task::spawn_blocking(move || -> anyhow::Result<Bytes> {
                let pad = usize::from(misalign);
                let mut data = vec![0u8; len + pad];
                file.read_exact_at(&mut data[pad..], offset)?;
                Ok(Bytes::from(data).slice(pad..))
            })
            .await?;
            log.in_flight.fetch_sub(1, Ordering::Relaxed);
            log.events.lock().expect("fetch log").push(FetchEvent {
                offset,
                len: len as u64,
                issued,
                done: epoch.elapsed().as_nanos() as u64,
            });
            read
        });
        Box::pin(async move { task.await? })
    }

    fn fetch_many(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        // One batched request of a real backend: every range is counted and
        // all of them are in flight together.
        let fetches: Vec<_> = ranges.into_iter().map(|range| self.fetch(range)).collect();
        Box::pin(futures::future::try_join_all(fetches))
    }

    fn describe(&self) -> String {
        "<source_read_probe file>".to_string()
    }
}

/// Bytes the read operations of the probe own, over all scans of a round.
#[derive(Default)]
struct Account {
    io: AtomicUsize,
    decode: AtomicUsize,
    peak_io: AtomicUsize,
    peak_decode: AtomicUsize,
    peak: AtomicUsize,
}

impl Account {
    fn charge(self: &Arc<Self>, bytes: usize, decode: bool) -> Charge {
        let (live, peak) = if decode {
            (&self.decode, &self.peak_decode)
        } else {
            (&self.io, &self.peak_io)
        };
        peak.fetch_max(
            live.fetch_add(bytes, Ordering::Relaxed) + bytes,
            Ordering::Relaxed,
        );
        self.peak.fetch_max(
            self.io.load(Ordering::Relaxed) + self.decode.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        Charge {
            account: Arc::clone(self),
            bytes,
            decode,
        }
    }
}

struct Charge {
    account: Arc<Account>,
    bytes: usize,
    decode: bool,
}

impl Drop for Charge {
    fn drop(&mut self) {
        let live = if self.decode {
            &self.account.decode
        } else {
            &self.account.io
        };
        live.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// What the engine's scan operation is to one file scan: the owner of its IO
/// payloads and of its chunks in flight, and the bearer of the admission for
/// decoding several selected chunks at once.
struct ProbeOperation {
    account: Arc<Account>,
    budget: Option<Arc<ScanCpuBudget>>,
}

impl VixReadOperation for ProbeOperation {
    fn is_cancelled(&self) -> bool {
        false
    }
    fn reserve_io(&self, bytes: usize) -> vortex_index::Result<Option<Arc<dyn Send + Sync>>> {
        Ok(Some(Arc::new(self.account.charge(bytes, false))))
    }
    fn scan_options(&self) -> NativeScanOptions {
        NativeScanOptions {
            selection_decode: self.budget.clone(),
            ..Default::default()
        }
    }
    fn reserve_conversion(&self, bytes: usize) -> vortex_index::Result<Box<dyn Send + Sync>> {
        Ok(Box::new(self.account.charge(bytes, true)))
    }
}

/// Fetches issued by each tenth of `wall`, cumulative, and the mean number
/// in flight over `wall`.
fn in_flight_profile(events: &[FetchEvent], start: u64, wall: Duration) -> ([usize; 10], f64) {
    let wall = wall.as_nanos().max(1) as u64;
    let mut issued = [0usize; 10];
    for event in events {
        let tenth = (event.issued.saturating_sub(start) * 10 / wall).min(9) as usize;
        for slot in &mut issued[tenth..] {
            *slot += 1;
        }
    }
    let busy: u64 = events.iter().map(|e| e.done - e.issued).sum();
    (issued, busy as f64 / wall as f64)
}

/// `VmRSS` and `VmHWM` of this process in bytes (Linux).
fn resident() -> (u64, u64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|rest| rest.split_whitespace().next()?.parse::<u64>().ok())
            .map_or(0, |kib| kib * 1024)
    };
    (field("VmRSS:"), field("VmHWM:"))
}

/// Restart the resident high-water mark of this process (Linux).
fn reset_resident_peak() {
    if let Err(error) = std::fs::write("/proc/self/clear_refs", "5") {
        eprintln!("cannot reset the resident peak: {error}");
    }
}

/// User and system CPU time of this process, exited threads included, in
/// milliseconds at the 10 ms resolution of the kernel's clock ticks (Linux).
fn process_cpu_ms() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // The command name may hold spaces: fields count from its closing ")".
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .map_or(Vec::new(), |(_, rest)| rest.split_whitespace().collect());
    let ticks = |index: usize| {
        fields
            .get(index)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    (ticks(11) + ticks(12)) * 10
}

/// Totals of a fetch log.
struct FetchSummary {
    calls: usize,
    bytes: u64,
    /// Sum of the durations of all fetches.
    busy_sum: Duration,
    /// Time during which at least one fetch was in flight.
    busy_union: Duration,
    /// Fetches issued while another one was in flight.
    overlapping: usize,
}

fn summarize(events: &[FetchEvent]) -> FetchSummary {
    let mut spans: Vec<(u64, u64)> = events.iter().map(|e| (e.issued, e.done)).collect();
    spans.sort_unstable();
    let mut union = 0u64;
    let mut overlapping = 0usize;
    let mut open: Option<(u64, u64)> = None;
    for (start, end) in spans {
        match &mut open {
            Some((_, open_end)) if start < *open_end => {
                overlapping += 1;
                *open_end = (*open_end).max(end);
            }
            _ => {
                if let Some((open_start, open_end)) = open {
                    union += open_end - open_start;
                }
                open = Some((start, end));
            }
        }
    }
    if let Some((open_start, open_end)) = open {
        union += open_end - open_start;
    }
    FetchSummary {
        calls: events.len(),
        bytes: events.iter().map(|e| e.len).sum(),
        busy_sum: Duration::from_nanos(events.iter().map(|e| e.done - e.issued).sum()),
        busy_union: Duration::from_nanos(union),
        overlapping,
    }
}

/// CPU time of this process, all threads, in nanoseconds (Linux).
fn process_cpu_ns() -> u64 {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return 0;
    };
    tasks
        .flatten()
        .filter_map(|task| std::fs::read_to_string(task.path().join("schedstat")).ok())
        .filter_map(|stat| stat.split_whitespace().next()?.parse::<u64>().ok())
        .sum()
}

/// CPU time of the calling thread in nanoseconds (Linux).
fn thread_cpu_ns() -> u64 {
    std::fs::read_to_string("/proc/thread-self/schedstat")
        .ok()
        .and_then(|stat| stat.split_whitespace().next()?.parse::<u64>().ok())
        .unwrap_or(0)
}

struct Options {
    files: Vec<String>,
    column: String,
    needle: String,
    ts_range: Option<(i64, i64)>,
    limit: usize,
    ascend: bool,
    projection: Vec<String>,
    delay: Duration,
    rounds: usize,
    parallel: usize,
    decode_threads: usize,
    merge: bool,
    concurrent_files: bool,
    prefix_decode: bool,
    misalign: bool,
    tail_bytes: Option<u64>,
    push_time_filter: bool,
    fetch_log: Option<String>,
    /// 0: no read operation; 1: an operation, serial decode; K: K chunks.
    decode_chunks: usize,
    scans: usize,
    pool_threads: Option<usize>,
    full_scan: bool,
    newest: Option<u64>,
}

fn parse_options() -> Options {
    let mut options = Options {
        files: Vec::new(),
        column: "user_id".to_string(),
        needle: String::new(),
        ts_range: None,
        limit: 500,
        ascend: true,
        projection: vec![
            "_timestamp".to_string(),
            "user_id".to_string(),
            "_source".to_string(),
        ],
        delay: Duration::ZERO,
        rounds: 1,
        parallel: 1,
        decode_threads: 0,
        merge: false,
        concurrent_files: false,
        prefix_decode: true,
        misalign: false,
        tail_bytes: None,
        push_time_filter: true,
        fetch_log: None,
        decode_chunks: 0,
        scans: 0,
        pool_threads: None,
        full_scan: false,
        newest: None,
    };
    let mut ts_start = None;
    let mut ts_end = None;
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = || {
            args.next()
                .unwrap_or_else(|| panic!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--file" => options.files.push(value()),
            "--column" => options.column = value(),
            "--needle" => options.needle = value(),
            "--ts-start" => ts_start = Some(value().parse().expect("--ts-start")),
            "--ts-end" => ts_end = Some(value().parse().expect("--ts-end")),
            "--limit" => options.limit = value().parse().expect("--limit"),
            "--order" => options.ascend = value() == "asc",
            "--projection" => {
                options.projection = value().split(',').map(str::to_string).collect();
            }
            "--delay-ms" => {
                options.delay = Duration::from_millis(value().parse().expect("--delay-ms"));
            }
            "--rounds" => options.rounds = value().parse().expect("--rounds"),
            "--parallel" => options.parallel = value().parse().expect("--parallel"),
            "--decode-threads" => {
                options.decode_threads = value().parse().expect("--decode-threads");
            }
            "--merge" => options.merge = true,
            "--concurrent-files" => options.concurrent_files = true,
            "--prefix" => options.prefix_decode = value() == "on",
            "--misalign" => options.misalign = true,
            "--tail-bytes" => options.tail_bytes = Some(value().parse().expect("--tail-bytes")),
            "--no-time-filter" => options.push_time_filter = false,
            "--fetch-log" => options.fetch_log = Some(value()),
            "--decode-chunks" => {
                options.decode_chunks = value().parse().expect("--decode-chunks");
            }
            "--scans" => options.scans = value().parse().expect("--scans"),
            "--pool-threads" => {
                options.pool_threads = Some(value().parse().expect("--pool-threads"));
            }
            "--full-scan" => options.full_scan = true,
            "--newest" => options.newest = Some(value().parse().expect("--newest")),
            other => panic!("unknown argument {other}"),
        }
    }
    assert!(!options.files.is_empty(), "--file is required");
    assert!(!options.needle.is_empty(), "--needle is required");
    assert!(options.parallel >= 1 && options.rounds >= 1);
    assert!(
        options.parallel == 1 || options.decode_chunks == 0,
        "--parallel is the prototype without a read operation"
    );
    options.ts_range = match (ts_start, ts_end) {
        (Some(start), Some(end)) => Some((start, end)),
        (None, None) => None,
        _ => panic!("--ts-start and --ts-end go together"),
    };
    options
}

/// The index phase of one file: its `limit` best candidates, best first.
fn candidates(
    options: &Options,
    path: &str,
    handle: &tokio::runtime::Handle,
) -> anyhow::Result<Vec<(i64, u32)>> {
    let source = CountingSource::open(path, options.delay, options.misalign, handle.clone())?;
    let started = Instant::now();
    let docs = VixDocs::open_ranged(Arc::clone(&source) as Arc<dyn VixRangeSource>)?;
    let open = summarize(&source.events());
    source.reset();
    // The engine clamps to the window only when the file reaches outside it.
    let clamp = options.ts_range.filter(|&(start, end)| {
        docs.zone_ts_bounds()
            .is_none_or(|(min, max)| min < start || max >= end)
    });
    let found = docs
        .eq_string_top_n(
            &options.column,
            &options.needle,
            clamp,
            options.limit,
            options.ascend,
        )?
        .ok_or_else(|| anyhow::anyhow!("{:?} is not a string docs column", options.column))?;
    let wall = started.elapsed();
    let reads = summarize(&source.events());
    println!(
        "  index phase: {} candidates | rows {} | row order {:?}, {} regions | window clamp {} | open {} reads {} B | candidates {} reads {} B, {} overlapping, max in flight {} | wall {:.1} ms",
        found.len(),
        docs.row_count(),
        docs.row_order(),
        docs.ts_desc_row_ranges().map_or(0, |regions| regions.len()),
        clamp.is_some(),
        open.calls,
        open.bytes,
        reads.calls,
        reads.bytes,
        reads.overlapping,
        source.log.max_in_flight.load(Ordering::Relaxed),
        wall.as_secs_f64() * 1e3,
    );
    Ok(found)
}

/// Keep, across all files, the rows of the `limit` best candidates: what
/// `SimpleSelectPruner::finalize` does for the files of one follower.
fn cut_across_files(per_file: &mut [Vec<(i64, u32)>], limit: usize, ascend: bool) {
    let mut all: Vec<(i64, usize, u32)> = per_file
        .iter()
        .enumerate()
        .flat_map(|(file, rows)| rows.iter().map(move |&(ts, row)| (ts, file, row)))
        .collect();
    if ascend {
        all.sort_unstable();
    } else {
        all.sort_unstable_by(|a, b| b.cmp(a));
    }
    all.truncate(limit);
    for rows in per_file.iter_mut() {
        rows.clear();
    }
    for (ts, file, row) in all {
        per_file[file].push((ts, row));
    }
}

/// What one fetch of selected rows produced and cost.
struct FetchOutcome {
    rows: usize,
    batches: usize,
    source_bytes: usize,
    arrow_bytes: usize,
    open_calls: usize,
    open_bytes: u64,
    reads: FetchSummary,
    max_in_flight: u64,
    wall: Duration,
    /// CPU of the scanning thread(s): decode and conversion.
    scan_cpu: Duration,
    /// CPU of the whole process, the fetch tasks included.
    process_cpu: Duration,
    events: Vec<FetchEvent>,
    /// The admission of the scan's selected chunks, when it had one.
    decode: Option<ScanCpuBudgetSnapshot>,
    /// Fetches issued by each tenth of the wall time, and the mean in flight.
    profile: ([usize; 10], f64),
}

/// Scan `rows` (ascending) of `docs` on the calling thread.
fn scan_rows(
    options: &Options,
    docs: &VixDocs,
    rows: &[u64],
) -> anyhow::Result<(usize, usize, usize, usize)> {
    let mut selected = roaring::RoaringTreemap::new();
    for row in rows {
        selected.insert(*row);
    }
    // The pushed equality reaches the scan as a bound. With a row selection
    // it adds no row filter and prunes nothing; it is passed as the engine
    // passes it.
    let bounds = [ColumnBound {
        column: options.column.clone(),
        min: Some((BoundValue::Str(options.needle.clone()), true)),
        max: Some((BoundValue::Str(options.needle.clone()), true)),
    }];
    let ts_range = options.ts_range.filter(|_| options.push_time_filter);
    let (mut out_rows, mut batches, mut source_bytes, mut arrow_bytes) = (0, 0, 0, 0);
    let mut on_batch = |batch: RecordBatch| {
        out_rows += batch.num_rows();
        batches += 1;
        arrow_bytes += batch.get_array_memory_size();
        if let Some(source) = batch
            .column_by_name("_source")
            .and_then(|column| column.as_any().downcast_ref::<StringViewArray>())
        {
            source_bytes += source.iter().flatten().map(str::len).sum::<usize>();
        }
        Ok(())
    };
    if let Some(newest) = options.newest {
        // The newest rows of the file, as an unfiltered `ORDER BY _timestamp
        // DESC LIMIT n` reads them: in stored order when the file is sorted
        // that way, through the region merge when it is a concatenation.
        if docs.row_order().is_ts_desc() {
            docs.scan_docs_selection_opts(
                Some(&options.projection),
                None,
                None,
                &[],
                Some(newest),
                options.decode_threads,
                &mut on_batch,
            )?;
        } else {
            docs.scan_docs_ts_desc_merged_selection(
                Some(&options.projection),
                None,
                None,
                &[],
                Some(newest),
                &mut || Ok(()),
                &mut on_batch,
            )?;
        }
    } else if options.full_scan {
        docs.scan_docs_selection_opts(
            Some(&options.projection),
            None,
            None,
            &[],
            None,
            options.decode_threads,
            &mut on_batch,
        )?;
    } else {
        docs.scan_docs_selection_opts(
            Some(&options.projection),
            Some(Selection::IncludeRoaring(selected)),
            ts_range,
            &bounds,
            None,
            options.decode_threads,
            &mut on_batch,
        )?;
    }
    Ok((out_rows, batches, source_bytes, arrow_bytes))
}

/// The fetch phase of one file: a fresh ranged open, then the point read,
/// under a read operation when `--decode-chunks` asks for one.
fn fetch_rows(
    options: &Options,
    path: &str,
    selected: &[(i64, u32)],
    handle: &tokio::runtime::Handle,
    account: &Arc<Account>,
) -> anyhow::Result<FetchOutcome> {
    let budget = NonZeroUsize::new(options.decode_chunks)
        .filter(|chunks| chunks.get() >= 2)
        .map(|chunks| Arc::new(ScanCpuBudget::for_selected_chunks(chunks)));
    let fetch = || fetch_rows_inner(options, path, selected, handle);
    let mut outcome = if options.decode_chunks == 0 {
        fetch()?
    } else {
        let operation = Arc::new(ProbeOperation {
            account: Arc::clone(account),
            budget: budget.clone(),
        });
        vortex_index::with_read_operation(operation, fetch)?
    };
    outcome.decode = budget.map(|budget| budget.snapshot());
    Ok(outcome)
}

fn fetch_rows_inner(
    options: &Options,
    path: &str,
    selected: &[(i64, u32)],
    handle: &tokio::runtime::Handle,
) -> anyhow::Result<FetchOutcome> {
    let mut rows: Vec<u64> = selected.iter().map(|&(_, row)| u64::from(row)).collect();
    rows.sort_unstable();
    let source = CountingSource::open(path, options.delay, options.misalign, handle.clone())?;
    let cpu_before = process_cpu_ns();
    let started = Instant::now();
    let scan_epoch = source.epoch.elapsed().as_nanos() as u64;
    let docs = VixDocs::open_ranged(Arc::clone(&source) as Arc<dyn VixRangeSource>)?;
    let open = summarize(&source.events());
    source.reset();
    let scan_cpu = AtomicU64::new(0);
    let totals = Mutex::new((0usize, 0usize, 0usize, 0usize));
    let run = |part: &[u64]| -> anyhow::Result<()> {
        let before = thread_cpu_ns();
        let (rows, batches, source_bytes, arrow_bytes) = scan_rows(options, &docs, part)?;
        scan_cpu.fetch_add(thread_cpu_ns() - before, Ordering::Relaxed);
        let mut totals = totals.lock().expect("totals");
        totals.0 += rows;
        totals.1 += batches;
        totals.2 += source_bytes;
        totals.3 += arrow_bytes;
        Ok(())
    };
    if options.parallel <= 1 || rows.len() < options.parallel {
        run(&rows)?;
    } else {
        // Prototype: K runs of the selected rows, one scan per thread.
        let per_part = rows.len().div_ceil(options.parallel);
        std::thread::scope(|scope| {
            let workers: Vec<_> = rows
                .chunks(per_part)
                .map(|part| scope.spawn(|| run(part)))
                .collect();
            workers
                .into_iter()
                .try_for_each(|worker| worker.join().expect("scan thread"))
        })?;
    }
    let wall = started.elapsed();
    let process_cpu = Duration::from_nanos(process_cpu_ns() - cpu_before);
    let events = source.events();
    let (out_rows, batches, source_bytes, arrow_bytes) = *totals.lock().expect("totals");
    Ok(FetchOutcome {
        rows: out_rows,
        batches,
        source_bytes,
        arrow_bytes,
        open_calls: open.calls,
        open_bytes: open.bytes,
        reads: summarize(&events),
        max_in_flight: source.log.max_in_flight.load(Ordering::Relaxed),
        wall,
        scan_cpu: Duration::from_nanos(scan_cpu.load(Ordering::Relaxed)),
        process_cpu,
        profile: in_flight_profile(&events, scan_epoch, wall),
        events,
        decode: None,
    })
}

/// Bytes of the fetched ranges that lie in the stored leaves of each
/// projected column. `None` when the docs blob is not where a core file
/// keeps it (directly after the four-byte container magic).
fn bytes_per_column(
    options: &Options,
    path: &str,
    events: &[FetchEvent],
    handle: &tokio::runtime::Handle,
) -> anyhow::Result<Option<Vec<(String, usize, usize, u64)>>> {
    const BLOB_BASE: u64 = 4;
    let file = File::open(path)?;
    let mut magic = [0u8; 4];
    file.read_exact_at(&mut magic, BLOB_BASE)?;
    if &magic != b"VTXF" {
        return Ok(None);
    }
    let source = CountingSource::open(path, Duration::ZERO, false, handle.clone())?;
    let docs = VixDocs::open_ranged(source as Arc<dyn VixRangeSource>)?;
    let mut out = Vec::new();
    for column in &options.projection {
        let leaves = docs.column_leaf_extents(column)?;
        let mut touched = 0usize;
        let mut bytes = 0u64;
        for &(offset, len) in &leaves {
            let (start, end) = (BLOB_BASE + offset, BLOB_BASE + offset + len);
            let covered: u64 = events
                .iter()
                .map(|e| {
                    (e.offset + e.len)
                        .min(end)
                        .saturating_sub(e.offset.max(start))
                })
                .sum();
            if covered > 0 {
                touched += 1;
                bytes += covered;
            }
        }
        out.push((column.clone(), leaves.len(), touched, bytes));
    }
    Ok(Some(out))
}

fn report(label: &str, outcome: &FetchOutcome) {
    let ms = |d: Duration| d.as_secs_f64() * 1e3;
    println!(
        "  {label}: rows {} in {} batches | _source {} B | arrow {} B | open {} reads {} B | scan {} reads {} B ({:.1} MiB), {} issued while another was in flight, max in flight {} | wall {:.1} ms | fetch time sum {:.1} ms, union {:.1} ms | scan thread CPU {:.1} ms | process CPU {:.1} ms",
        outcome.rows,
        outcome.batches,
        outcome.source_bytes,
        outcome.arrow_bytes,
        outcome.open_calls,
        outcome.open_bytes,
        outcome.reads.calls,
        outcome.reads.bytes,
        outcome.reads.bytes as f64 / (1024.0 * 1024.0),
        outcome.reads.overlapping,
        outcome.max_in_flight,
        ms(outcome.wall),
        ms(outcome.reads.busy_sum),
        ms(outcome.reads.busy_union),
        ms(outcome.scan_cpu),
        ms(outcome.process_cpu),
    );
    println!(
        "    reads issued by each tenth of the wall time {:?}, mean in flight {:.2}",
        outcome.profile.0, outcome.profile.1,
    );
    if let Some(decode) = &outcome.decode {
        println!(
            "    chunks at once: {} offered to the pool, {} decoded there, {} decoded on the scan thread, peak {} in flight, peak {} B admitted | pool decode {:.1} ms, queue wait {:.1} ms, callbacks {:.1} ms",
            decode.submitted,
            decode.completed,
            decode.inline_fallbacks,
            decode.peak_jobs,
            decode.peak_bytes,
            decode.conversion_wall_ns as f64 / 1e6,
            decode.queue_wait_ns as f64 / 1e6,
            decode.callback_wall_ns as f64 / 1e6,
        );
    }
}

/// `--scans M`: M fetches at once, each with its own thread, open and read
/// operation, cycling over the files.
fn concurrent_scans(
    options: &Options,
    per_file: &[Vec<(i64, u32)>],
    handle: &tokio::runtime::Handle,
) -> anyhow::Result<()> {
    let mib = |bytes: u64| bytes as f64 / (1024.0 * 1024.0);
    for round in 0..options.rounds {
        let account = Arc::new(Account::default());
        reset_resident_peak();
        let (resident_before, _) = resident();
        let cpu_before = process_cpu_ms();
        let barrier = Barrier::new(options.scans);
        let started = Instant::now();
        let outcomes: Vec<anyhow::Result<FetchOutcome>> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..options.scans)
                .map(|scan| {
                    let file = scan % options.files.len();
                    let (barrier, account) = (&barrier, &account);
                    scope.spawn(move || {
                        barrier.wait();
                        fetch_rows(
                            options,
                            &options.files[file],
                            &per_file[file],
                            handle,
                            account,
                        )
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().expect("scan thread"))
                .collect()
        });
        let all = started.elapsed();
        let cpu = process_cpu_ms() - cpu_before;
        let (_, resident_peak) = resident();
        let outcomes = outcomes.into_iter().collect::<anyhow::Result<Vec<_>>>()?;
        let mut walls: Vec<f64> = outcomes
            .iter()
            .map(|outcome| outcome.wall.as_secs_f64() * 1e3)
            .collect();
        walls.sort_by(f64::total_cmp);
        let sum = |value: fn(&FetchOutcome) -> u64| outcomes.iter().map(value).sum::<u64>();
        let decode = |value: fn(&ScanCpuBudgetSnapshot) -> u64| {
            outcomes
                .iter()
                .filter_map(|outcome| outcome.decode.as_ref())
                .map(value)
                .sum::<u64>()
        };
        println!(
            "round {round}: scans {} | chunks at once {} | wall per scan min {:.1} median {:.1} mean {:.1} max {:.1} ms | all scans {:.1} ms | process CPU {} ms | rows {} batches {} | reads {} bytes {:.1} MiB, max in flight per scan {} | resident before {:.1} MiB, peak {:.1} MiB, rise {:.1} MiB | owned peak {:.1} MiB (IO payloads peak {:.1} MiB, chunks in flight peak {:.1} MiB) | offered {} pool {} scan thread {}",
            options.scans,
            options.decode_chunks,
            walls[0],
            walls[walls.len() / 2],
            walls.iter().sum::<f64>() / walls.len() as f64,
            walls[walls.len() - 1],
            all.as_secs_f64() * 1e3,
            cpu,
            sum(|outcome| outcome.rows as u64),
            sum(|outcome| outcome.batches as u64),
            sum(|outcome| outcome.reads.calls as u64),
            mib(sum(|outcome| outcome.reads.bytes)),
            outcomes
                .iter()
                .map(|outcome| outcome.max_in_flight)
                .max()
                .unwrap_or(0),
            mib(resident_before),
            mib(resident_peak),
            mib(resident_peak.saturating_sub(resident_before)),
            mib(account.peak.load(Ordering::Relaxed) as u64),
            mib(account.peak_io.load(Ordering::Relaxed) as u64),
            mib(account.peak_decode.load(Ordering::Relaxed) as u64),
            decode(|snapshot| snapshot.submitted),
            decode(|snapshot| snapshot.completed),
            decode(|snapshot| snapshot.inline_fallbacks),
        );
        if account.io.load(Ordering::Relaxed) + account.decode.load(Ordering::Relaxed) != 0 {
            anyhow::bail!("a read operation still owns bytes after its scan");
        }
    }
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let options = parse_options();
    vortex_index::set_source_prefix_decode(options.prefix_decode);
    if let Some(tail) = options.tail_bytes {
        vortex_index::set_tail_fetch_size(tail);
    }
    if let Some(threads) = options.pool_threads {
        vortex_index::configure_shared_cpu_executor(threads);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(64)
        .enable_all()
        .build()?;
    let handle = runtime.handle().clone();
    println!(
        "{} = <needle>, window {:?}, limit {}, order {}, projection {:?}, delay {} ms, prefix decode {}, parallel {}, merge {}, concurrent files {}, misalign {}, time filter pushed {}",
        options.column,
        options.ts_range,
        options.limit,
        if options.ascend { "asc" } else { "desc" },
        options.projection,
        options.delay.as_millis(),
        options.prefix_decode,
        options.parallel,
        options.merge,
        options.concurrent_files,
        options.misalign,
        options.push_time_filter,
    );

    let mut per_file = Vec::with_capacity(options.files.len());
    for path in &options.files {
        println!("file {}", path.rsplit('/').next().unwrap_or(path));
        per_file.push(candidates(&options, path, &handle)?);
    }
    // Where each file's candidates stand in the order of all of them.
    let mut order: Vec<(i64, usize)> = per_file
        .iter()
        .enumerate()
        .flat_map(|(file, rows)| rows.iter().map(move |&(ts, _)| (ts, file)))
        .collect();
    if options.ascend {
        order.sort_unstable();
    } else {
        order.sort_unstable_by(|a, b| b.cmp(a));
    }
    for (file, rows) in per_file.iter().enumerate() {
        let in_result = order
            .iter()
            .take(options.limit)
            .filter(|&&(_, owner)| owner == file)
            .count();
        println!(
            "file {file}: {} candidates, {in_result} of them among the {} best of all {} files",
            rows.len(),
            options.limit,
            per_file.len(),
        );
    }
    if options.merge {
        cut_across_files(&mut per_file, options.limit, options.ascend);
        for (file, rows) in per_file.iter().enumerate() {
            println!("file {file}: {} rows left after the cut", rows.len());
        }
    }

    if options.scans > 0 {
        return concurrent_scans(&options, &per_file, &handle);
    }
    let account = Arc::new(Account::default());
    for round in 0..options.rounds {
        println!("round {round}");
        reset_resident_peak();
        let (resident_before, _) = resident();
        let started = Instant::now();
        let outcomes: Vec<anyhow::Result<FetchOutcome>> = if options.concurrent_files {
            std::thread::scope(|scope| {
                let workers: Vec<_> = options
                    .files
                    .iter()
                    .zip(&per_file)
                    .map(|(path, rows)| {
                        let (options, handle, account) = (&options, &handle, &account);
                        scope.spawn(move || fetch_rows(options, path, rows, handle, account))
                    })
                    .collect();
                workers
                    .into_iter()
                    .map(|worker| worker.join().expect("fetch thread"))
                    .collect()
            })
        } else {
            options
                .files
                .iter()
                .zip(&per_file)
                .map(|(path, rows)| fetch_rows(&options, path, rows, &handle, &account))
                .collect()
        };
        let all = started.elapsed();
        for (file, outcome) in outcomes.into_iter().enumerate() {
            let outcome = outcome?;
            report(&format!("fetch file {file}"), &outcome);
            if round == 0 {
                if let Some(columns) =
                    bytes_per_column(&options, &options.files[file], &outcome.events, &handle)?
                {
                    for (column, leaves, touched, bytes) in columns {
                        println!(
                            "    column {column}: {touched} of {leaves} stored leaves inside the fetched ranges, {bytes} B"
                        );
                    }
                }
                if let Some(path) = &options.fetch_log {
                    let mut lines = String::from("offset,len,issued_ns,done_ns\n");
                    for e in &outcome.events {
                        lines
                            .push_str(&format!("{},{},{},{}\n", e.offset, e.len, e.issued, e.done));
                    }
                    std::fs::write(format!("{path}.{file}.csv"), lines)?;
                }
            }
        }
        let (_, resident_peak) = resident();
        println!(
            "  all files: wall {:.1} ms | resident before {} B, peak {} B | owned peak {} B (IO payloads peak {} B, chunks in flight peak {} B)",
            all.as_secs_f64() * 1e3,
            resident_before,
            resident_peak,
            account.peak.load(Ordering::Relaxed),
            account.peak_io.load(Ordering::Relaxed),
            account.peak_decode.load(Ordering::Relaxed),
        );
    }
    Ok(())
}
