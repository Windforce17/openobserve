//! Local IO probe of the docs-column string equality (`VixDocs::eq_string_top_n`,
//! `eq_string_count`, `eq_string_histogram`) over a ranged source.
//!
//! The data object is wrapped in a [`VixRangeSource`] that plans every batch like the
//! querier's fetch layer (overlaps merged, neighbours coalesced across gaps of at most
//! 1 MiB, ten physical reads of a batch in flight), counts the logical ranges, batches
//! and physical reads that reach it, and delays every physical read by a fixed time on
//! a tokio runtime, so reads issued together overlap and reads issued one after another
//! add up. Wall time under a delay therefore shows how many dependent rounds an
//! evaluation needs; local page-cache reads stand in for the storage itself.
//!
//! Usage:
//!   docs_eq_io_probe FILE.vix COLUMN NEEDLE [--window START,END] [--clamp START,END]
//!     [--limit N] [--delays MS,MS,..] [--cases asc,desc,count,hist] [--bucket-us N]
//!     [--trace] [--mem]
//!   docs_eq_io_probe --synthetic ROWS,DENSE_TAIL_ROWS [--dense-value VALUE] [--regions N]
//!     COLUMN NEEDLE [same options]
//!
//! `--window` is the query window in microseconds: the clamp is derived like the
//! querier does (none when the file lies inside the window). `--clamp` forces one.
//! `--synthetic` builds a timestamp-descending file in memory whose column `user_id`
//! equals `dense` (or `--dense-value`) in its oldest DENSE_TAIL_ROWS rows and a unique
//! value `u<digits>`, in no order, elsewhere. The zone statistics exclude a needle
//! that sorts outside those values (`dense`) and cannot exclude one inside (`u5`).
//! `--regions N` stores the rows as N equal timestamp-descending runs, each newer than
//! the one before it (a concatenation-order file with N proven regions).
//! `--mem` evaluates the whole object from memory instead (no source reads).
//! Row contents are never printed: counts, timestamps, offsets and timings only.

use std::{
    fs::File,
    ops::Range,
    os::unix::fs::FileExt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, bail, ensure};
use arrow::{
    array::{ArrayRef, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema},
};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, future::BoxFuture};
use vortex_index::{VixDocs, VixRangeSource, VixReadOperation, VixWriter, VixWriterOptions};

/// The querier's coalescing gap (`object_store::OBJECT_STORE_COALESCE_DEFAULT`).
const COALESCE_GAP: u64 = 1024 * 1024;
/// Physical reads of one batch the querier keeps in flight (`spawn_ranges`).
const BATCH_READS_IN_FLIGHT: usize = 10;

#[derive(Clone)]
struct PhysicalRead {
    batch: usize,
    range: Range<u64>,
    issued_us: u64,
    done_us: u64,
}

#[derive(Default)]
struct IoLog {
    /// Logical ranges per batch, in batch order.
    batches: Vec<usize>,
    logical_bytes: u64,
    reads: Vec<PhysicalRead>,
}

enum Backing {
    File(Arc<File>),
    Memory(Bytes),
}

struct ProbeSource {
    backing: Backing,
    len: u64,
    delay: Duration,
    handle: tokio::runtime::Handle,
    epoch: Instant,
    log: Arc<Mutex<IoLog>>,
    in_flight: Arc<AtomicUsize>,
    max_in_flight: Arc<AtomicUsize>,
    fail_after: Option<usize>,
}

fn read_backing(backing: &Backing, range: Range<u64>) -> anyhow::Result<Bytes> {
    match backing {
        Backing::File(file) => {
            let mut bytes = vec![0; usize::try_from(range.end - range.start)?];
            file.read_exact_at(&mut bytes, range.start)?;
            Ok(Bytes::from(bytes))
        }
        Backing::Memory(data) => {
            Ok(data.slice(usize::try_from(range.start)?..usize::try_from(range.end)?))
        }
    }
}

/// `plan_ranges` of `src/search/src/vix/source.rs` without its byte budget.
fn plan(ranges: &[Range<u64>], max_gap: u64) -> Vec<Range<u64>> {
    let mut sorted: Vec<Range<u64>> = ranges
        .iter()
        .filter(|range| range.start != range.end)
        .cloned()
        .collect();
    sorted.sort_unstable_by_key(|range| range.start);
    let mut physical: Vec<Range<u64>> = Vec::with_capacity(sorted.len());
    for range in sorted {
        if let Some(last) = physical.last_mut()
            && range.start <= last.end
        {
            last.end = last.end.max(range.end);
            continue;
        }
        physical.push(range);
    }
    let max_gap = max_gap.min(COALESCE_GAP);
    let mut coalesced: Vec<Range<u64>> = Vec::with_capacity(physical.len());
    for range in physical {
        if let Some(last) = coalesced.last_mut()
            && range.start - last.end <= max_gap
        {
            last.end = range.end;
            continue;
        }
        coalesced.push(range);
    }
    coalesced
}

impl VixRangeSource for ProbeSource {
    fn len(&self) -> u64 {
        self.len
    }

    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let read = self.fetch_many(vec![range]);
        Box::pin(async move { Ok(read.await?.remove(0)) })
    }

    fn fetch_many(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        self.fetch_many_sparse(ranges, COALESCE_GAP)
    }

    fn fetch_many_sparse(
        &self,
        ranges: Vec<Range<u64>>,
        max_gap: u64,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        let physical = plan(&ranges, max_gap);
        let batch = {
            let mut log = self.log.lock().unwrap();
            log.batches.push(ranges.len());
            log.logical_bytes += ranges.iter().map(|r| r.end - r.start).sum::<u64>();
            log.batches.len() - 1
        };
        let backing = match &self.backing {
            Backing::File(file) => Backing::File(Arc::clone(file)),
            Backing::Memory(data) => Backing::Memory(data.clone()),
        };
        let backing = Arc::new(backing);
        let (delay, epoch, fail_after) = (self.delay, self.epoch, self.fail_after);
        let log = Arc::clone(&self.log);
        let in_flight = Arc::clone(&self.in_flight);
        let max_in_flight = Arc::clone(&self.max_in_flight);
        let (tx, rx) = tokio::sync::oneshot::channel();
        // Like the querier's source: the work starts when the batch is requested,
        // on the IO runtime, whatever executor polls the returned future.
        self.handle.spawn(async move {
            let work = async {
                let fetched: Vec<Bytes> = futures::stream::iter(physical.iter().cloned())
                    .map(|range| {
                        let backing = Arc::clone(&backing);
                        let log = Arc::clone(&log);
                        let in_flight = Arc::clone(&in_flight);
                        let max_in_flight = Arc::clone(&max_in_flight);
                        async move {
                            let issued_us = epoch.elapsed().as_micros() as u64;
                            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                            max_in_flight.fetch_max(now, Ordering::SeqCst);
                            if !delay.is_zero() {
                                tokio::time::sleep(delay).await;
                            }
                            let ordinal = log.lock().unwrap().reads.len();
                            if fail_after.is_some_and(|limit| ordinal >= limit) {
                                in_flight.fetch_sub(1, Ordering::SeqCst);
                                bail!("injected read failure at physical read {ordinal}");
                            }
                            let read_range = range.clone();
                            let bytes = tokio::task::spawn_blocking(move || {
                                read_backing(&backing, read_range)
                            })
                            .await??;
                            in_flight.fetch_sub(1, Ordering::SeqCst);
                            log.lock().unwrap().reads.push(PhysicalRead {
                                batch,
                                range,
                                issued_us,
                                done_us: epoch.elapsed().as_micros() as u64,
                            });
                            Ok(bytes)
                        }
                    })
                    .buffered(BATCH_READS_IN_FLIGHT)
                    .try_collect()
                    .await?;
                let mut result = Vec::with_capacity(ranges.len());
                for range in &ranges {
                    if range.start == range.end {
                        result.push(Bytes::new());
                        continue;
                    }
                    let index = physical.partition_point(|p| p.start <= range.start) - 1;
                    let start = (range.start - physical[index].start) as usize;
                    let end = (range.end - physical[index].start) as usize;
                    result.push(fetched[index].slice(start..end));
                }
                Ok::<_, anyhow::Error>(result)
            };
            let _ = tx.send(work.await);
        });
        Box::pin(async move { rx.await.context("probe IO task dropped")? })
    }

    fn describe(&self) -> String {
        "docs_eq_io_probe".to_string()
    }
}

/// Stands for the querier's read operation: records the largest reader ownership
/// (retained plus pending bytes) the evaluation reported for admission.
#[derive(Default)]
struct ProbeOperation {
    peak_owned: AtomicUsize,
    cancelled: AtomicBool,
}

impl VixReadOperation for ProbeOperation {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }
    fn check_memory(&self, owned: usize) -> vortex_index::Result<()> {
        self.peak_owned.fetch_max(owned, Ordering::Relaxed);
        Ok(())
    }
    fn try_check_memory(&self, owned: usize) -> vortex_index::Result<bool> {
        self.peak_owned.fetch_max(owned, Ordering::Relaxed);
        Ok(true)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Asc,
    Desc,
    Count,
    Hist,
}

impl Case {
    fn parse(name: &str) -> anyhow::Result<Self> {
        Ok(match name {
            "asc" => Self::Asc,
            "desc" => Self::Desc,
            "count" => Self::Count,
            "hist" => Self::Hist,
            other => bail!("unknown case {other:?} (asc, desc, count, hist)"),
        })
    }
    fn name(self) -> &'static str {
        match self {
            Self::Asc => "asc",
            Self::Desc => "desc",
            Self::Count => "count",
            Self::Hist => "hist",
        }
    }
}

fn fnv(hash: &mut u64, value: u64) {
    for byte in value.to_le_bytes() {
        *hash ^= u64::from(byte);
        *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
}

/// Dependent rounds: a read belongs to a new round when it was issued after a read of
/// the current round had already returned. Only meaningful under a delay.
fn rounds(reads: &[PhysicalRead]) -> usize {
    let mut sorted: Vec<&PhysicalRead> = reads.iter().collect();
    sorted.sort_unstable_by_key(|read| read.issued_us);
    let mut rounds = 0;
    let mut first_done = 0u64;
    for read in sorted {
        if rounds == 0 || read.issued_us >= first_done {
            rounds += 1;
            first_done = read.done_us;
        } else {
            first_done = first_done.min(read.done_us);
        }
    }
    rounds
}

struct Settings {
    column: String,
    needle: String,
    window: Option<(i64, i64)>,
    clamp: Option<(i64, i64)>,
    limit: usize,
    bucket_us: u64,
    trace: bool,
    mem: bool,
    fail_after: Option<usize>,
}

fn synthetic(
    rows: usize,
    dense_tail: usize,
    dense_value: &str,
    regions: usize,
) -> anyhow::Result<Bytes> {
    ensure!(dense_tail <= rows, "dense tail exceeds the row count");
    ensure!(
        (1..=rows.max(1)).contains(&regions),
        "regions must be 1..=rows"
    );
    let region_rows = rows.div_ceil(regions).max(1);
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("user_id", DataType::Utf8, true),
    ]));
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            concat_row_order: regions > 1,
            ..Default::default()
        },
        false,
    );
    const BATCH: usize = 64 * 1024;
    let mut row = 0usize;
    while row < rows {
        let end = (row + BATCH).min(rows);
        // newest first inside a region, one microsecond apart
        let ts: Vec<i64> = (row..end)
            .map(|i| {
                let start = i / region_rows * region_rows;
                let end = (start + region_rows).min(rows);
                1_700_000_000_000_000 + (start + (end - i)) as i64
            })
            .collect();
        let users: Vec<String> = (row..end)
            .map(|i| {
                if i >= rows - dense_tail {
                    dense_value.to_string()
                } else {
                    format!(
                        "u{:012}",
                        (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 24
                    )
                }
            })
            .collect();
        let sources: Vec<String> = (row..end)
            .map(|i| {
                format!(
                    "{{\"_timestamp\":{},\"user_id\":\"{}\"}}",
                    ts[i - row],
                    users[i - row]
                )
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)) as ArrayRef,
                Arc::new(StringArray::from_iter_values(
                    users.iter().map(String::as_str),
                )),
            ],
        )?;
        writer.push_batch_with_source(
            &batch,
            &StringArray::from_iter_values(sources.iter().map(String::as_str)),
            None,
        )?;
        row = end;
    }
    let (data, _index) = writer.finish()?;
    Ok(Bytes::from(data))
}

fn run_case(
    runtime: &tokio::runtime::Runtime,
    backing: &Backing,
    len: u64,
    settings: &Settings,
    case: Case,
    delay_ms: u64,
) -> anyhow::Result<()> {
    let log = Arc::new(Mutex::new(IoLog::default()));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let operation = Arc::new(ProbeOperation::default());
    let epoch = Instant::now();
    let source: Arc<dyn VixRangeSource> = Arc::new(ProbeSource {
        backing: match backing {
            Backing::File(file) => Backing::File(Arc::clone(file)),
            Backing::Memory(data) => Backing::Memory(data.clone()),
        },
        len,
        delay: Duration::from_millis(delay_ms),
        handle: runtime.handle().clone(),
        epoch,
        log: Arc::clone(&log),
        in_flight: Arc::new(AtomicUsize::new(0)),
        max_in_flight: Arc::clone(&max_in_flight),
        fail_after: settings.fail_after,
    });
    let whole = match (settings.mem, backing) {
        (false, _) => None,
        (true, Backing::Memory(data)) => Some(data.clone()),
        (true, Backing::File(_)) => Some(read_backing(backing, 0..len)?),
    };
    let op: Arc<dyn VixReadOperation> = operation.clone();
    let outcome = vortex_index::with_read_operation(op, || -> anyhow::Result<_> {
        let opened = Instant::now();
        let docs = match whole {
            Some(data) => VixDocs::open(data)?,
            None => VixDocs::open_ranged_data_only(source)?,
        };
        let open_ms = opened.elapsed().as_secs_f64() * 1e3;
        let shape = match docs.ts_desc_row_ranges() {
            None => "regions=unproven".to_string(),
            Some(regions) => {
                let mut rows: Vec<u64> = regions.iter().map(|r| r.end - r.start).collect();
                rows.sort_unstable();
                format!(
                    "regions={} region_rows_min={} median={} max={}",
                    rows.len(),
                    rows.first().copied().unwrap_or(0),
                    rows.get(rows.len() / 2).copied().unwrap_or(0),
                    rows.last().copied().unwrap_or(0),
                )
            }
        };
        let shape = format!(
            "ts_desc={} {shape} zone_chunks={}",
            docs.row_order().is_ts_desc(),
            docs.zone_chunks().map_or(0, <[_]>::len),
        );
        let open_batches = log.lock().unwrap().batches.len();
        let clamp = match (settings.clamp, settings.window) {
            (Some(clamp), _) => Some(clamp),
            (None, Some((start, end))) => {
                let zones = docs
                    .zone_chunks()
                    .context("the file has no zone table to derive its time bounds from")?;
                let min = zones
                    .iter()
                    .map(|z| z.ts_min)
                    .min()
                    .context("empty zones")?;
                let max = zones
                    .iter()
                    .map(|z| z.ts_max)
                    .max()
                    .context("empty zones")?;
                (!(min >= start && max < end)).then(|| (start.max(min), end.min(max + 1)))
            }
            (None, None) => None,
        };
        let evaluated = Instant::now();
        let summary = match case {
            Case::Asc | Case::Desc => {
                let rows = docs.eq_string_top_n(
                    &settings.column,
                    &settings.needle,
                    clamp,
                    settings.limit,
                    case == Case::Asc,
                )?;
                match rows {
                    None => "result=unservable".to_string(),
                    Some(rows) => {
                        let mut hash = 0xcbf2_9ce4_8422_2325u64;
                        for (ts, row) in &rows {
                            fnv(&mut hash, *ts as u64);
                            fnv(&mut hash, u64::from(*row));
                        }
                        format!(
                            "rows={} first_ts={} last_ts={} first_row={} last_row={} hash={hash:016x}",
                            rows.len(),
                            rows.first().map_or(-1, |r| r.0),
                            rows.last().map_or(-1, |r| r.0),
                            rows.first().map_or(-1, |r| i64::from(r.1)),
                            rows.last().map_or(-1, |r| i64::from(r.1)),
                        )
                    }
                }
            }
            Case::Count => match docs.eq_string_count(&settings.column, &settings.needle, clamp)? {
                None => "result=unservable".to_string(),
                Some(count) => format!("count={count}"),
            },
            Case::Hist => {
                let (start, end) = settings
                    .window
                    .or(settings.clamp)
                    .context("the histogram case needs --window or --clamp")?;
                let buckets = usize::try_from((end - start) as u64 / settings.bucket_us + 1)?;
                match docs.eq_string_histogram(
                    &settings.column,
                    &settings.needle,
                    clamp,
                    start,
                    settings.bucket_us,
                    buckets,
                    0,
                )? {
                    None => "result=unservable".to_string(),
                    Some(histogram) => format!(
                        "histogram_total={} buckets={histogram:?}",
                        histogram.iter().sum::<u64>()
                    ),
                }
            }
        };
        let eval_ms = evaluated.elapsed().as_secs_f64() * 1e3;
        Ok((
            summary,
            open_ms,
            eval_ms,
            open_batches,
            clamp,
            docs.row_count(),
            shape,
        ))
    });
    let log = log.lock().unwrap();
    let (summary, open_ms, eval_ms, open_batches, clamp, row_count, shape) = match outcome {
        Ok(outcome) => outcome,
        Err(error) => {
            println!(
                "case={} delay_ms={delay_ms} error={error:#} physical_reads={}",
                case.name(),
                log.reads.len()
            );
            return Ok(());
        }
    };
    // Completion order is not issue order: split the phases by batch.
    let eval_reads: Vec<PhysicalRead> = log
        .reads
        .iter()
        .filter(|read| read.batch >= open_batches)
        .cloned()
        .collect();
    let open_physical = log.reads.len() - eval_reads.len();
    let eval_batches = &log.batches[open_batches..];
    let eval_logical: usize = eval_batches.iter().sum();
    let eval_bytes: u64 = eval_reads.iter().map(|r| r.range.end - r.range.start).sum();
    let open_bytes: u64 = log
        .reads
        .iter()
        .filter(|read| read.batch < open_batches)
        .map(|r| r.range.end - r.range.start)
        .sum();
    println!(
        "case={} delay_ms={delay_ms} rows_in_file={row_count} {shape} clamp={clamp:?} | open: batches={open_batches} \
         physical_reads={open_physical} bytes={open_bytes} wall_ms={open_ms:.1} | eval: logical_ranges={eval_logical} \
         batches={} largest_batch={} physical_reads={} bytes={eval_bytes} rounds={} max_in_flight={} \
         wall_ms={eval_ms:.1} | peak_owned_bytes={} | {summary}",
        case.name(),
        eval_batches.len(),
        eval_batches.iter().max().copied().unwrap_or(0),
        eval_reads.len(),
        rounds(&eval_reads),
        max_in_flight.load(Ordering::SeqCst),
        operation.peak_owned.load(Ordering::Relaxed),
    );
    if settings.trace {
        let mut sorted = eval_reads.clone();
        sorted.sort_unstable_by_key(|read| read.issued_us);
        for read in sorted {
            println!(
                "  read batch={} ranges_in_batch={} issued_ms={:.2} done_ms={:.2} offset={} len={}",
                read.batch,
                log.batches[read.batch],
                read.issued_us as f64 / 1e3,
                read.done_us as f64 / 1e3,
                read.range.start,
                read.range.end - read.range.start,
            );
        }
    }
    Ok(())
}

fn pair(raw: &str) -> anyhow::Result<(i64, i64)> {
    let (a, b) = raw.split_once(',').context("expected START,END")?;
    Ok((a.trim().parse()?, b.trim().parse()?))
}

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut positional: Vec<String> = Vec::new();
    let mut settings = Settings {
        column: String::new(),
        needle: String::new(),
        window: None,
        clamp: None,
        limit: 500,
        bucket_us: 60_000_000,
        trace: false,
        mem: false,
        fail_after: None,
    };
    let mut delays: Vec<u64> = vec![0, 40, 100];
    let mut cases = vec![Case::Asc, Case::Desc, Case::Count, Case::Hist];
    let mut synthetic_shape: Option<(usize, usize)> = None;
    let mut dense_value = "dense".to_string();
    let mut regions = 1usize;
    let mut index = 0;
    while index < args.len() {
        let flag = args[index].as_str();
        let takes_value = matches!(
            flag,
            "--window"
                | "--clamp"
                | "--limit"
                | "--bucket-us"
                | "--delays"
                | "--cases"
                | "--synthetic"
                | "--dense-value"
                | "--regions"
                | "--fail-after"
        );
        let value = if takes_value {
            index += 1;
            args.get(index)
                .with_context(|| format!("{flag} needs a value"))?
                .as_str()
        } else {
            ""
        };
        match flag {
            "--window" => settings.window = Some(pair(value)?),
            "--clamp" => settings.clamp = Some(pair(value)?),
            "--limit" => settings.limit = value.parse()?,
            "--bucket-us" => settings.bucket_us = value.parse()?,
            "--delays" => {
                delays = value
                    .split(',')
                    .map(|ms| ms.trim().parse())
                    .collect::<Result<_, _>>()?
            }
            "--cases" => {
                cases = value
                    .split(',')
                    .map(|name| Case::parse(name.trim()))
                    .collect::<Result<_, _>>()?
            }
            "--synthetic" => {
                let (rows, dense) = pair(value)?;
                synthetic_shape = Some((usize::try_from(rows)?, usize::try_from(dense)?));
            }
            "--dense-value" => dense_value = value.to_string(),
            "--regions" => regions = value.parse()?,
            "--fail-after" => settings.fail_after = Some(value.parse()?),
            "--trace" => settings.trace = true,
            "--mem" => settings.mem = true,
            other => positional.push(other.to_string()),
        }
        index += 1;
    }
    let (backing, len) = match synthetic_shape {
        Some((rows, dense)) => {
            ensure!(
                positional.len() == 2,
                "expected COLUMN NEEDLE with --synthetic"
            );
            let data = synthetic(rows, dense, &dense_value, regions)?;
            println!(
                "synthetic file: rows={rows} dense_tail_rows={dense} dense_value={dense_value} \
                 regions={regions} bytes={}",
                data.len()
            );
            let len = data.len() as u64;
            (Backing::Memory(data), len)
        }
        None => {
            ensure!(positional.len() == 3, "expected FILE.vix COLUMN NEEDLE");
            let file = File::open(&positional[0]).with_context(|| positional[0].clone())?;
            let len = file.metadata()?.len();
            println!("file: bytes={len}");
            positional.remove(0);
            (Backing::File(Arc::new(file)), len)
        }
    };
    settings.column = positional[0].clone();
    settings.needle = positional[1].clone();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()?;
    for case in cases {
        for &delay in &delays {
            run_case(&runtime, &backing, len, &settings, case, delay)?;
        }
    }
    Ok(())
}
