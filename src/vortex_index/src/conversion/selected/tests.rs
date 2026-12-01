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

//! Several selected chunks at once: the batches, their order and what is
//! left behind, against the serial loop and against the rows a file was
//! built from.

use std::{
    ops::Range,
    sync::{
        OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread::ThreadId,
    time::Duration,
};

use arrow::{
    array::{Array, ArrayRef as ArrowArrayRef, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
};
use bytes::Bytes;
use futures::future::BoxFuture;
use vortex::{array::IntoArray, buffer::Buffer, scan::selection::Selection};

use super::*;
use crate::{
    NativeScanOptions, VixDocs, VixRangeSource, VixWriter, VixWriterOptions, with_read_operation,
};

struct Owner {
    live: Arc<AtomicUsize>,
    bytes: usize,
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.live.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// A read operation that counts the bytes its chunks in flight reserve.
#[derive(Default)]
struct Operation {
    budget: Option<Arc<ScanCpuBudget>>,
    cancelled: AtomicBool,
    refuse: AtomicBool,
    live: Arc<AtomicUsize>,
    peak: AtomicUsize,
}

impl Operation {
    fn new(chunks: usize) -> Arc<Self> {
        Arc::new(Self {
            budget: NonZeroUsize::new(chunks)
                .filter(|chunks| chunks.get() > 1)
                .map(|chunks| Arc::new(ScanCpuBudget::for_selected_chunks(chunks))),
            ..Default::default()
        })
    }
}

impl VixReadOperation for Operation {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
    fn scan_options(&self) -> NativeScanOptions {
        NativeScanOptions {
            selection_decode: self.budget.clone(),
            ..Default::default()
        }
    }
    fn reserve_conversion(&self, bytes: usize) -> Result<Box<dyn Send + Sync>> {
        if self.refuse.load(Ordering::SeqCst) {
            return Err(VixError::InvalidQuery("injected memory refusal".into()));
        }
        let live = self.live.fetch_add(bytes, Ordering::SeqCst) + bytes;
        self.peak.fetch_max(live, Ordering::SeqCst);
        Ok(Box::new(Owner {
            live: self.live.clone(),
            bytes,
        }))
    }
}

fn budget(chunks: usize, bytes: usize) -> Arc<ScanCpuBudget> {
    Arc::new(ScanCpuBudget::new(
        NonZeroUsize::new(chunks).unwrap(),
        NonZeroUsize::new(bytes).unwrap(),
    ))
}

fn idle(budget: &ScanCpuBudget) -> bool {
    let state = budget.state.lock();
    state.jobs == 0 && state.bytes == 0
}

/// Chunk `index` of a scan: its length names it.
fn chunk(index: usize) -> ArrayRef {
    Buffer::from(vec![0u8; index + 1]).into_array()
}

fn index_batch(index: usize) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "chunk",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(vec![index as i64]))],
    )
    .unwrap()
}

fn index_of(batch: &RecordBatch) -> usize {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0) as usize
}

/// What the decodes of a scan did, as the decoder saw it.
#[derive(Default)]
struct Decodes {
    started: AtomicUsize,
    running: AtomicUsize,
    most_running: AtomicUsize,
    threads: Mutex<Vec<ThreadId>>,
}

impl Decodes {
    /// A decoder that takes `pause` per chunk and then does `decode`.
    fn decoder(
        self: &Arc<Self>,
        pause: Duration,
        decode: impl Fn(usize) -> Result<RecordBatch> + Send + Sync + 'static,
    ) -> Decode {
        let seen = self.clone();
        Arc::new(move |array: ArrayRef| {
            let index = array.len() - 1;
            seen.started.fetch_add(1, Ordering::SeqCst);
            seen.threads.lock().push(std::thread::current().id());
            let running = seen.running.fetch_add(1, Ordering::SeqCst) + 1;
            seen.most_running.fetch_max(running, Ordering::SeqCst);
            std::thread::sleep(pause);
            seen.running.fetch_sub(1, Ordering::SeqCst);
            decode(index)
        })
    }
}

/// Run `chunks` through the controller; the indexes delivered and the result.
fn run(
    chunks: impl Iterator<Item = VortexResult<ArrayRef>>,
    operation: &Arc<Operation>,
    scan: &Arc<ScanCpuBudget>,
    process: &Arc<ScanCpuBudget>,
    decode: Decode,
    mut on_batch: impl FnMut(usize) -> Result<()>,
) -> (Vec<usize>, Result<()>) {
    let mut delivered = Vec::new();
    let result = decode_chunks_within(
        chunks,
        operation.clone(),
        scan.clone(),
        process,
        decode,
        &mut |batch| {
            let index = index_of(&batch);
            delivered.push(index);
            on_batch(index)
        },
    );
    (delivered, result)
}

fn all(count: usize) -> impl Iterator<Item = VortexResult<ArrayRef>> {
    (0..count).map(|index| Ok(chunk(index)))
}

const ROOMY: usize = 1 << 30;

#[test]
fn batches_arrive_in_scan_order_with_a_bounded_number_in_flight() {
    let operation = Operation::new(0);
    let (scan, process) = (budget(3, ROOMY), budget(64, ROOMY));
    let decodes = Arc::new(Decodes::default());
    // Later chunks finish first: order must not follow completion.
    let decode = decodes.decoder(Duration::from_millis(1), |index| {
        std::thread::sleep(Duration::from_micros(((47 - index) % 5 * 400) as u64));
        Ok(index_batch(index))
    });
    let (delivered, result) = run(all(48), &operation, &scan, &process, decode, |_| Ok(()));
    result.unwrap();
    assert_eq!(delivered, (0..48).collect::<Vec<_>>());
    assert_eq!(decodes.started.load(Ordering::SeqCst), 48);
    assert!(decodes.most_running.load(Ordering::SeqCst) <= 3);
    assert_eq!(scan.snapshot().peak_jobs, 3);
    assert!(idle(&scan) && idle(&process));
    assert_eq!(operation.live.load(Ordering::SeqCst), 0);
    assert!(operation.peak.load(Ordering::SeqCst) > 0);
}

#[test]
fn a_refused_admission_decodes_on_the_scan_thread() {
    let here = std::thread::current().id();
    // The operation's memory, the scan's bytes, the process's bytes.
    for refusal in 0..3 {
        let operation = Operation::new(0);
        operation.refuse.store(refusal == 0, Ordering::SeqCst);
        let scan = budget(4, if refusal == 1 { 1 } else { ROOMY });
        let process = budget(64, if refusal == 2 { 1 } else { ROOMY });
        let decodes = Arc::new(Decodes::default());
        let decode = decodes.decoder(Duration::ZERO, |index| Ok(index_batch(index)));
        let (delivered, result) = run(all(20), &operation, &scan, &process, decode, |_| Ok(()));
        result.unwrap();
        assert_eq!(delivered, (0..20).collect::<Vec<_>>());
        assert!(decodes.threads.lock().iter().all(|thread| *thread == here));
        assert_eq!(decodes.most_running.load(Ordering::SeqCst), 1);
        let snapshot = scan.snapshot();
        assert_eq!((snapshot.submitted, snapshot.inline_fallbacks), (0, 20));
        assert!(idle(&scan) && idle(&process));
        assert_eq!(operation.live.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn the_process_bound_holds_over_scans_running_at_once() {
    // Room for one chunk in the process, four per scan, three scans.
    let process = budget(1, ROOMY);
    let operation = Operation::new(0);
    let decodes = Arc::new(Decodes::default());
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                let scan = budget(4, ROOMY);
                let decode =
                    decodes.decoder(Duration::from_micros(300), |index| Ok(index_batch(index)));
                let (delivered, result) =
                    run(all(24), &operation, &scan, &process, decode, |_| Ok(()));
                result.unwrap();
                assert_eq!(delivered, (0..24).collect::<Vec<_>>());
                assert!(idle(&scan));
            });
        }
    });
    assert_eq!(process.snapshot().peak_jobs, 1);
    // No two chunks were reserved at once: the largest is 24 rows long.
    let largest = chunk_bytes(&chunk(23)).unwrap();
    assert!(operation.peak.load(Ordering::SeqCst) <= largest);
    // A scan without room decodes on its own thread, as it does today.
    assert!(decodes.most_running.load(Ordering::SeqCst) <= 3);
    assert!(idle(&process));
    assert_eq!(operation.live.load(Ordering::SeqCst), 0);
}

#[test]
fn chunks_no_worker_has_started_decode_on_the_scan_thread() {
    // Occupy every worker of the pool, so that offered chunks only queue.
    let workers = crate::cpu_executor::shared_cpu_thread_count().unwrap();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let entered = Arc::new(AtomicUsize::new(0));
    for _ in 0..workers {
        let (gate, entered) = (gate.clone(), entered.clone());
        crate::cpu_executor::submit_conversion(Box::new(move || {
            entered.fetch_add(1, Ordering::SeqCst);
            let mut open = gate.0.lock();
            while !*open {
                gate.1.wait(&mut open);
            }
        }))
        .unwrap();
    }
    while entered.load(Ordering::SeqCst) < workers {
        std::thread::sleep(Duration::from_millis(1));
    }
    let here = std::thread::current().id();
    let operation = Operation::new(0);
    let (scan, process) = (budget(4, ROOMY), budget(64, ROOMY));
    let decodes = Arc::new(Decodes::default());
    let decode = decodes.decoder(Duration::ZERO, |index| Ok(index_batch(index)));
    let (delivered, result) = run(all(12), &operation, &scan, &process, decode.clone(), |_| {
        Ok(())
    });
    // A cancellation between two chunks of the scan's thread: the second is
    // not decoded, as the serial loop checks before each decode.
    let cancelled = Operation::new(0);
    let cancelled_scan = budget(4, ROOMY);
    let (cancelled_delivered, cancelled_result) = run(
        all(4),
        &cancelled,
        &cancelled_scan,
        &process,
        decode,
        |_| {
            cancelled.cancelled.store(true, Ordering::SeqCst);
            Ok(())
        },
    );
    *gate.0.lock() = true;
    gate.1.notify_all();
    result.unwrap();
    assert!(matches!(cancelled_result, Err(VixError::Cancelled)));
    assert_eq!(cancelled_delivered, vec![0]);
    assert_eq!(decodes.started.load(Ordering::SeqCst), 12 + 1);
    assert!(idle(&cancelled_scan));
    assert_eq!(cancelled.live.load(Ordering::SeqCst), 0);
    assert_eq!(delivered, (0..12).collect::<Vec<_>>());
    assert!(decodes.threads.lock().iter().all(|thread| *thread == here));
    let snapshot = scan.snapshot();
    assert_eq!((snapshot.completed, snapshot.inline_fallbacks), (0, 12));
    assert!(idle(&scan) && idle(&process));
    assert_eq!(operation.live.load(Ordering::SeqCst), 0);
    // The offers a worker reaches later find their chunks taken.
    let (sender, receiver) = std::sync::mpsc::channel();
    crate::cpu_executor::submit_conversion(Box::new(move || sender.send(()).unwrap())).unwrap();
    receiver.recv().unwrap();
    assert_eq!(decodes.started.load(Ordering::SeqCst), 12 + 1);
}

#[test]
fn a_cancelled_scan_stops_and_leaves_nothing_behind() {
    let operation = Operation::new(0);
    let (scan, process) = (budget(4, ROOMY), budget(64, ROOMY));
    let decodes = Arc::new(Decodes::default());
    let decode = decodes.decoder(Duration::from_millis(2), |index| Ok(index_batch(index)));
    let cancel = operation.clone();
    let (delivered, result) = run(all(40), &operation, &scan, &process, decode, |index| {
        if index == 1 {
            cancel.cancelled.store(true, Ordering::SeqCst);
        }
        Ok(())
    });
    assert!(matches!(result, Err(VixError::Cancelled)));
    assert_eq!(delivered, vec![0, 1]);
    // Nothing started after the cancellation: the two delivered chunks and
    // at most those in flight with them, of forty.
    assert!(decodes.started.load(Ordering::SeqCst) <= 2 + 4);
    // No decode outlives the scan.
    assert_eq!(decodes.running.load(Ordering::SeqCst), 0);
    assert!(idle(&scan) && idle(&process));
    assert_eq!(operation.live.load(Ordering::SeqCst), 0);
}

#[test]
fn a_failing_chunk_ends_the_scan_where_the_serial_loop_does() {
    // A chunk that does not decode, a chunk the scan could not read, and a
    // receiver that fails: the chunks before it arrive, then its error.
    for failure in 0..3 {
        let operation = Operation::new(0);
        let (scan, process) = (budget(4, ROOMY), budget(64, ROOMY));
        let decodes = Arc::new(Decodes::default());
        let decode = decodes.decoder(Duration::from_micros(200), move |index| {
            if failure == 0 && index == 7 {
                return Err(VixError::Malformed("chunk 7 does not decode".into()));
            }
            Ok(index_batch(index))
        });
        let chunks = (0..20).map(|index| {
            if failure == 1 && index == 7 {
                Err(vortex::error::vortex_err!("chunk 7 cannot be read"))
            } else {
                Ok(chunk(index))
            }
        });
        let (delivered, result) = run(chunks, &operation, &scan, &process, decode, |index| {
            if failure == 2 && index == 6 {
                return Err(VixError::InvalidQuery("the receiver failed".into()));
            }
            Ok(())
        });
        let error = result.unwrap_err().to_string();
        let expected = [
            "chunk 7 does not decode",
            "chunk 7 cannot be read",
            "the receiver failed",
        ][failure];
        assert!(error.contains(expected), "{error}");
        assert_eq!(delivered, (0..7).collect::<Vec<_>>());
        assert_eq!(decodes.running.load(Ordering::SeqCst), 0);
        assert!(idle(&scan) && idle(&process));
        assert_eq!(operation.live.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn a_panicking_decode_unwinds_on_the_scan_thread() {
    let operation = Operation::new(0);
    let (scan, process) = (budget(4, ROOMY), budget(64, ROOMY));
    let decodes = Arc::new(Decodes::default());
    let decode = decodes.decoder(Duration::from_micros(200), |index| {
        assert!(index != 5, "chunk 5 panics");
        Ok(index_batch(index))
    });
    let mut delivered = Vec::new();
    let panic = catch_unwind(AssertUnwindSafe(|| {
        decode_chunks_within(
            all(20),
            operation.clone(),
            scan.clone(),
            &process,
            decode,
            &mut |batch| {
                delivered.push(index_of(&batch));
                Ok(())
            },
        )
    }))
    .expect_err("the panic reaches the scan thread");
    let message = panic
        .downcast_ref::<&str>()
        .map(|message| message.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .expect("panic message");
    assert!(message.contains("chunk 5 panics"), "{message}");
    assert_eq!(delivered, (0..5).collect::<Vec<_>>());
    assert_eq!(decodes.running.load(Ordering::SeqCst), 0);
    assert!(idle(&scan) && idle(&process));
    assert_eq!(operation.live.load(Ordering::SeqCst), 0);
}

// ---- A written file, through the scan a search makes for selected rows ----

const ROWS: usize = 16 * 1024;
const VALUE_BYTES: usize = 1024;
/// Where a data object keeps its docs blob: after the container magic.
const BLOB_BASE: u64 = 4;

fn mix(row: usize, salt: u64) -> u64 {
    let mut x = (row as u64 ^ salt.wrapping_mul(0x9e37_79b9_7f4a_7c15)).wrapping_add(salt);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// A log line of `VALUE_BYTES`: fields that repeat from row to row around
/// a few that do not, which the writer stores in zstd frames as it does the
/// `_source` of typical JSON logs.
fn source_value(row: usize) -> String {
    let mut value = format!(
        "{{\"level\":\"info\",\"service\":\"gateway-{}\",\"request_id\":\"{:016x}\"",
        row % 13,
        mix(row, 1)
    );
    for part in 0..6 {
        value.push_str(&format!(
            ",\"upstream_{part}\":{{\"route\":\"/api/v1/resource/{}/items\",\"status\":200,\
             \"span\":\"{:016x}{:016x}{:016x}\",\"note\":\"request completed\"}}",
            (row + part) % 97,
            mix(row, 3 * part as u64 + 2),
            mix(row, 3 * part as u64 + 3),
            mix(row, 3 * part as u64 + 4)
        ));
    }
    value.push_str(",\"pad\":\"");
    assert!(value.len() + 2 <= VALUE_BYTES, "{} bytes", value.len());
    while value.len() + 2 < VALUE_BYTES {
        value.push('.');
    }
    value.push_str("\"}");
    value
}

fn timestamp(row: usize) -> i64 {
    (ROWS - row) as i64
}

struct Fixture {
    data: Bytes,
    /// Rows and blob-relative bytes of every stored `_source` chunk.
    chunks: Vec<(Range<u64>, Range<u64>)>,
}

const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

impl Fixture {
    /// Where the zstd frame of `_source` chunk `chunk` starts in the file.
    fn frame(&self, chunk: usize) -> usize {
        let window = (BLOB_BASE + self.chunks[chunk].1.start) as usize
            ..(BLOB_BASE + self.chunks[chunk].1.end) as usize;
        let magic = self.data[window.clone()]
            .windows(4)
            .position(|bytes| bytes == ZSTD_MAGIC)
            .expect("a zstd frame in the chunk");
        window.start + magic
    }
}

/// One file of 16 MiB of `_source` in chunks of about 2 MiB.
fn fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("user_id", DataType::Utf8, true),
        ]));
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                encode_threads: 1,
                docs_chunk_bytes: 2 * 1024 * 1024,
                ..Default::default()
            },
            false,
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values((0..ROWS).map(timestamp))) as ArrowArrayRef,
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|row| format!("user-{}", row % 7)),
                )),
            ],
        )
        .unwrap();
        let source = StringArray::from_iter_values((0..ROWS).map(source_value));
        writer
            .push_batch_with_source(&batch, &source, None)
            .unwrap();
        let (data, _) = writer.finish().unwrap();
        let data = Bytes::from(data);
        assert_eq!(&data[BLOB_BASE as usize..BLOB_BASE as usize + 4], b"VTXF");
        let docs = VixDocs::open(data.clone()).unwrap();
        let chunks: Vec<_> =
            crate::container::blob_column_leaves(docs.docs_blob_handle(), "_source", None)
                .unwrap()
                .expect("_source leaves")
                .into_iter()
                .map(|leaf| (leaf.rows, leaf.bytes))
                .collect();
        assert!(chunks.len() >= 6, "{} _source chunks", chunks.len());
        let fixture = Fixture { data, chunks };
        for chunk in 0..fixture.chunks.len() {
            // Every chunk is stored as a zstd frame.
            fixture.frame(chunk);
        }
        fixture
    })
}

/// A source over bytes whose reads fail once they reach past `fail_beyond`.
struct FaultSource {
    data: Bytes,
    fail_beyond: AtomicU64,
}

impl VixRangeSource for FaultSource {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }
    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let result = if range.end > self.fail_beyond.load(Ordering::SeqCst) {
            Err(anyhow::anyhow!("injected read failure"))
        } else {
            Ok(self.data.slice(range.start as usize..range.end as usize))
        };
        Box::pin(async move { result })
    }
    fn describe(&self) -> String {
        "<selected chunk test>".to_string()
    }
}

fn open(data: Bytes) -> (VixDocs, Arc<FaultSource>) {
    let source = Arc::new(FaultSource {
        data,
        fail_beyond: AtomicU64::new(u64::MAX),
    });
    let docs = VixDocs::open_ranged(source.clone() as Arc<dyn VixRangeSource>).unwrap();
    (docs, source)
}

/// What one scan of selected rows gave its receiver.
struct Scanned {
    batches: Vec<RecordBatch>,
    result: anyhow::Result<()>,
    operation: Arc<Operation>,
}

impl Scanned {
    /// `(_timestamp, _source)` of every row, in the order received.
    fn rows(&self) -> Vec<(i64, String)> {
        let mut rows = Vec::new();
        for batch in &self.batches {
            let ts = batch.column_by_name("_timestamp").unwrap();
            let ts = ts.as_any().downcast_ref::<Int64Array>().unwrap();
            let source = batch.column_by_name("_source").unwrap();
            let source = arrow::compute::cast(source, &DataType::Utf8).unwrap();
            let source = source.as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..batch.num_rows() {
                rows.push((ts.value(row), source.value(row).to_string()));
            }
        }
        rows
    }

    fn sizes(&self) -> Vec<(usize, usize)> {
        self.batches
            .iter()
            .map(|batch| (batch.num_rows(), batch.get_array_memory_size()))
            .collect()
    }

    fn nothing_left(&self) {
        assert_eq!(self.operation.live.load(Ordering::SeqCst), 0);
        if let Some(budget) = &self.operation.budget {
            assert!(idle(budget));
        }
    }
}

/// The scan a search makes for the rows an index selected, decoding
/// `at_once` chunks at once (1: the serial loop).
fn scan(
    docs: &VixDocs,
    at_once: usize,
    projection: &[&str],
    rows: &[u64],
    ts_range: Option<(i64, i64)>,
    limit: Option<u64>,
    mut on_batch: impl FnMut(&Operation, usize) -> anyhow::Result<()>,
) -> Scanned {
    let operation = Operation::new(at_once);
    let projection: Vec<String> = projection.iter().map(|name| name.to_string()).collect();
    let mut selected = roaring::RoaringTreemap::new();
    selected.extend(rows.iter().copied());
    let mut batches = Vec::new();
    let result = with_read_operation(operation.clone(), || {
        docs.scan_docs_selection_opts(
            Some(&projection),
            Some(Selection::IncludeRoaring(selected)),
            ts_range,
            &[],
            limit,
            0,
            &mut |batch| {
                batches.push(batch);
                on_batch(&operation, batches.len() - 1)
            },
        )
    });
    Scanned {
        batches,
        result,
        operation,
    }
}

const PROJECTION: [&str; 3] = ["_timestamp", "_source", "user_id"];

/// Scan serially and four chunks at once; both must succeed with the same
/// batches, which are returned.
fn same_batches(
    rows: &[u64],
    ts_range: Option<(i64, i64)>,
    limit: Option<u64>,
) -> (Scanned, Scanned) {
    let (docs, _) = open(fixture().data.clone());
    let serial = scan(&docs, 1, &PROJECTION, rows, ts_range, limit, |_, _| Ok(()));
    let at_once = scan(&docs, 4, &PROJECTION, rows, ts_range, limit, |_, _| Ok(()));
    serial.result.as_ref().unwrap();
    at_once.result.as_ref().unwrap();
    assert_eq!(serial.batches, at_once.batches);
    assert_eq!(serial.sizes(), at_once.sizes());
    serial.nothing_left();
    at_once.nothing_left();
    let snapshot = at_once.operation.budget.as_ref().unwrap().snapshot();
    // Every chunk went through the admission: decoded on a worker or here.
    assert_eq!(
        (snapshot.completed + snapshot.inline_fallbacks) as usize,
        at_once.batches.len()
    );
    (serial, at_once)
}

fn expected(rows: &[u64]) -> Vec<(i64, String)> {
    rows.iter()
        .map(|&row| (timestamp(row as usize), source_value(row as usize)))
        .collect()
}

#[test]
fn one_selected_row() {
    let row = fixture().chunks[3].0.start + 17;
    let (serial, at_once) = same_batches(&[row], None, None);
    assert_eq!(at_once.batches.len(), 1);
    assert_eq!(serial.rows(), expected(&[row]));
}

#[test]
fn every_row_of_a_chunk() {
    let rows: Vec<u64> = fixture().chunks[2].0.clone().collect();
    let (serial, at_once) = same_batches(&rows, None, None);
    assert_eq!(at_once.batches.len(), 1);
    assert_eq!(serial.rows(), expected(&rows));
}

#[test]
fn a_selection_with_gaps() {
    // Runs, single rows and untouched chunks, up to the last row.
    let chunks = &fixture().chunks;
    let mut rows = Vec::new();
    for (index, (range, _)) in chunks.iter().enumerate() {
        match index % 4 {
            0 => rows.extend([range.start, range.start + 1, range.end - 1]),
            1 => rows.extend((range.start + 100..range.start + 400).step_by(7)),
            2 => {}
            _ => rows.push(range.start + (range.end - range.start) / 2),
        }
    }
    rows.push(ROWS as u64 - 1);
    rows.sort_unstable();
    rows.dedup();
    let (serial, at_once) = same_batches(&rows, None, None);
    assert!(at_once.batches.len() >= 4);
    assert_eq!(
        at_once
            .operation
            .budget
            .as_ref()
            .unwrap()
            .snapshot()
            .peak_jobs,
        4
    );
    assert_eq!(serial.rows(), expected(&rows));
}

#[test]
fn a_time_filter_that_drops_selected_rows() {
    // Two rows of every chunk; the window keeps those of the middle chunks.
    let chunks = &fixture().chunks;
    let rows: Vec<u64> = chunks
        .iter()
        .flat_map(|(range, _)| [range.start + 3, range.end - 3])
        .collect();
    let newest = timestamp(chunks[1].0.start as usize);
    let oldest = timestamp(chunks[chunks.len() - 2].0.end as usize - 1);
    let window = (oldest, newest + 1);
    let (serial, _) = same_batches(&rows, Some(window), None);
    let kept: Vec<u64> = rows
        .iter()
        .copied()
        .filter(|&row| (window.0..window.1).contains(&timestamp(row as usize)))
        .collect();
    assert!(!kept.is_empty() && kept.len() < rows.len());
    assert_eq!(serial.rows(), expected(&kept));
}

#[test]
fn a_limit() {
    let chunks = &fixture().chunks;
    let rows: Vec<u64> = chunks
        .iter()
        .flat_map(|(range, _)| range.start + 10..range.start + 20)
        .collect();
    for limit in [1, 25, 10 * chunks.len() as u64] {
        let (serial, _) = same_batches(&rows, None, Some(limit));
        assert_eq!(serial.rows(), expected(&rows[..limit as usize]));
    }
}

#[test]
fn an_empty_selection() {
    let (serial, at_once) = same_batches(&[], None, None);
    assert!(serial.batches.is_empty() && at_once.batches.is_empty());
}

#[test]
fn a_cancellation_in_the_middle() {
    let chunks = &fixture().chunks;
    let rows: Vec<u64> = chunks.iter().map(|(range, _)| range.start + 5).collect();
    let (docs, _) = open(fixture().data.clone());
    for at_once in [1, 4] {
        let scanned = scan(
            &docs,
            at_once,
            &PROJECTION,
            &rows,
            None,
            None,
            |operation, batch| {
                if batch == 1 {
                    operation.cancelled.store(true, Ordering::SeqCst);
                }
                Ok(())
            },
        );
        let error = scanned.result.as_ref().unwrap_err();
        assert!(
            matches!(error.downcast_ref::<VixError>(), Some(VixError::Cancelled)),
            "{error:#}"
        );
        assert_eq!(scanned.rows(), expected(&rows[..2]));
        scanned.nothing_left();
    }
}

#[test]
fn a_failing_read() {
    // Two chunks are read; the read of a third, far from them, fails.
    let chunks = &fixture().chunks;
    let failing = chunks.len() - 3;
    // Too far to share a read with the second chunk, and not in the tail
    // the handle holds from its open.
    assert!(chunks[failing].1.start - chunks[1].1.end > 1024 * 1024);
    assert!(
        fixture().data.len() as u64 - (BLOB_BASE + chunks[failing].1.end)
            > crate::container::DEFAULT_TAIL_FETCH_BYTES
    );
    let rows = [
        chunks[0].0.start + 1,
        chunks[1].0.start + 1,
        chunks[failing].0.start + 1,
    ];
    let mut delivered = Vec::new();
    for at_once in [1, 4] {
        let (docs, source) = open(fixture().data.clone());
        // The first scan of a handle reads the footer of the blob.
        scan(
            &docs,
            1,
            &["_source"],
            &rows[..1],
            None,
            None,
            |_, _| Ok(()),
        )
        .result
        .unwrap();
        source
            .fail_beyond
            .store(BLOB_BASE + chunks[failing].1.start, Ordering::SeqCst);
        let scanned = scan(&docs, at_once, &["_source"], &rows, None, None, |_, _| {
            Ok(())
        });
        let error = format!("{:#}", scanned.result.as_ref().unwrap_err());
        assert!(error.contains("injected read failure"), "{error}");
        scanned.nothing_left();
        delivered.push(scanned.batches);
    }
    assert_eq!(delivered[0], delivered[1]);
    let sources: Vec<String> = delivered[0]
        .iter()
        .flat_map(|batch| {
            let source = arrow::compute::cast(batch.column(0), &DataType::Utf8).unwrap();
            let source = source.as_any().downcast_ref::<StringArray>().unwrap();
            source
                .iter()
                .map(|value| value.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        sources,
        [
            source_value(rows[0] as usize),
            source_value(rows[1] as usize)
        ]
    );
}

#[test]
fn a_corrupt_chunk() {
    let chunks = &fixture().chunks;
    let corrupt = 3;
    let frame = fixture().frame(corrupt);
    let rows: Vec<u64> = chunks.iter().map(|(range, _)| range.start + 9).collect();
    // A frame that no longer starts as one, whose decoded size is unknown;
    // and a frame whose header stands but whose first block has the
    // reserved type, which fails where it is decompressed.
    for header_stands in [false, true] {
        let mut data = fixture().data.to_vec();
        if header_stands {
            let descriptor = data[frame + 4];
            let single_segment = descriptor & 0x20 != 0;
            let dictionary_id = [0, 1, 2, 4][(descriptor & 3) as usize];
            let content_size = match descriptor >> 6 {
                0 => usize::from(single_segment),
                1 => 2,
                2 => 4,
                _ => 8,
            };
            let block = frame + 5 + usize::from(!single_segment) + dictionary_id + content_size;
            data[block] |= 0b110;
        } else {
            data[frame..frame + 4].fill(0);
        }
        let data = Bytes::from(data);
        let mut outcomes = Vec::new();
        for at_once in [1, 4] {
            let (docs, _) = open(data.clone());
            let scanned = scan(
                &docs,
                at_once,
                &PROJECTION,
                &rows,
                None,
                None,
                |_, _| Ok(()),
            );
            let error = format!("{:#}", scanned.result.as_ref().unwrap_err());
            scanned.nothing_left();
            outcomes.push((scanned.rows(), error));
        }
        assert_eq!(outcomes[0], outcomes[1]);
        assert_eq!(outcomes[0].0, expected(&rows[..corrupt]));
    }
}

#[test]
fn a_batch_decoded_on_a_worker_does_not_keep_its_chunk() {
    // One row of every chunk: each batch owns about one value, not the
    // megabytes its chunk decodes to, exactly as from the serial loop.
    let chunks = &fixture().chunks;
    let rows: Vec<u64> = chunks.iter().map(|(range, _)| range.start + 40).collect();
    let chunk_bytes = (chunks[0].0.end - chunks[0].0.start) as usize * VALUE_BYTES;
    assert!(chunk_bytes >= 1024 * 1024);
    let (docs, _) = open(fixture().data.clone());
    let serial = scan(&docs, 1, &PROJECTION, &rows, None, None, |_, _| Ok(()));
    serial.result.as_ref().unwrap();
    let mut on_workers = 0;
    for _ in 0..10 {
        let at_once = scan(&docs, 4, &PROJECTION, &rows, None, None, |_, _| Ok(()));
        at_once.result.as_ref().unwrap();
        assert_eq!(at_once.sizes(), serial.sizes());
        for (rows, bytes) in at_once.sizes() {
            assert_eq!(rows, 1);
            assert!(bytes < 16 * VALUE_BYTES, "{bytes} bytes for one row");
        }
        at_once.nothing_left();
        on_workers = at_once
            .operation
            .budget
            .as_ref()
            .unwrap()
            .snapshot()
            .completed;
        if on_workers > 0 {
            break;
        }
    }
    assert!(on_workers > 0, "no chunk was decoded on a pool worker");
}
