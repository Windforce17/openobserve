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

//! Micro-benchmark of `str_match_ignore_case` over one batch of log-like text.
//!
//! "after" is the registered UDF inside the expression that
//! `Condition::to_physical_expr` builds for an OR of substring conditions.
//! "before" is the same expression tree with every call replaced by
//! [`BaseStrMatchIgnoreCase`], the kernel as it was at 04742ce7a (one
//! `to_lowercase` copy of every row, then `memmem`).
//!
//! ```text
//! cargo test -p search --release --test str_match_bench -- --ignored --nocapture --test-threads=1
//! ```
//!
//! Pin the process to one core (`taskset -c N`) on a machine with mixed core
//! types; both sides are interleaved, so load affects them alike.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    hint::black_box,
    sync::Arc,
    time::{Duration, Instant},
};

use arrow::{
    array::{Array, ArrayRef, AsArray, BooleanArray, StringViewArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::{
    common::{
        cast::{as_large_string_array, as_string_array, as_string_view_array},
        config::ConfigOptions,
        exec_err,
        tree_node::{Transformed, TreeNode},
    },
    error::Result,
    logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
        Volatility,
    },
    physical_expr::{PhysicalExpr, ScalarFunctionExpr},
    scalar::ScalarValue,
};
use search::{datafusion::udf::STR_MATCH_UDF_IGNORE_CASE_NAME, index::Condition};

struct CountingAllocator;

thread_local! {
    static TRACK: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
    static ALLOCATED_BYTES: Cell<u64> = const { Cell::new(0) };
}

fn record_allocation(bytes: usize) {
    if TRACK.try_with(Cell::get).unwrap_or(false) {
        let _ = ALLOCATIONS.try_with(|n| n.set(n.get() + 1));
        let _ = ALLOCATED_BYTES.try_with(|n| n.set(n.get() + bytes as u64));
    }
}

// SAFETY: every operation delegates unchanged to System. The thread-local
// counters hold only integers and never allocate.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_allocation(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// `str_match_ignore_case` as it was evaluated at 04742ce7a.
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
struct BaseStrMatchIgnoreCase {
    signature: Signature,
}

impl BaseStrMatchIgnoreCase {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8]
                    .into_iter()
                    .map(|haystack| TypeSignature::Exact(vec![haystack, DataType::Utf8]))
                    .collect(),
                Volatility::Stable,
            ),
        }
    }
}

impl ScalarUDFImpl for BaseStrMatchIgnoreCase {
    fn name(&self) -> &str {
        STR_MATCH_UDF_IGNORE_CASE_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [
            ColumnarValue::Array(haystack),
            ColumnarValue::Scalar(needle),
        ] = args.args.as_slice()
        else {
            return exec_err!("the benchmark passes a column and a constant needle");
        };
        let (ScalarValue::Utf8(Some(needle))
        | ScalarValue::Utf8View(Some(needle))
        | ScalarValue::LargeUtf8(Some(needle))) = needle
        else {
            return exec_err!("the benchmark passes a string needle");
        };
        let mut needle = needle.to_string();
        needle.make_ascii_lowercase();
        let finder = memchr::memmem::Finder::new(needle.as_bytes());
        let array = match haystack.data_type() {
            DataType::Utf8 => base_match_strings(as_string_array(haystack)?.iter(), &finder),
            DataType::LargeUtf8 => {
                base_match_strings(as_large_string_array(haystack)?.iter(), &finder)
            }
            DataType::Utf8View => {
                base_match_strings(as_string_view_array(haystack)?.iter(), &finder)
            }
            data_type => return exec_err!("unexpected haystack type {data_type}"),
        };
        Ok(ColumnarValue::from(Arc::new(array) as ArrayRef))
    }
}

fn base_match_strings<'a>(
    haystacks: impl Iterator<Item = Option<&'a str>>,
    finder: &memchr::memmem::Finder<'_>,
) -> BooleanArray {
    haystacks
        .map(|haystack| {
            haystack.map(|haystack| finder.find(haystack.to_lowercase().as_bytes()).is_some())
        })
        .collect()
}

/// The same tree with every `str_match_ignore_case` call evaluated by `udf`.
fn with_udf(expr: Arc<dyn PhysicalExpr>, udf: &Arc<ScalarUDF>) -> Arc<dyn PhysicalExpr> {
    expr.transform(|node| {
        let Some(call) = node.downcast_ref::<ScalarFunctionExpr>() else {
            return Ok(Transformed::no(node));
        };
        assert_eq!(call.name(), STR_MATCH_UDF_IGNORE_CASE_NAME);
        Ok(Transformed::yes(Arc::new(ScalarFunctionExpr::new(
            call.name(),
            udf.clone(),
            call.args().to_vec(),
            Arc::new(Field::new(call.name(), DataType::Boolean, true)),
            Arc::new(ConfigOptions::default()),
        )) as Arc<dyn PhysicalExpr>))
    })
    .unwrap()
    .data
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn pick<'a>(&mut self, values: &[&'a str]) -> &'a str {
        values[self.below(values.len() as u64) as usize]
    }

    fn hex(&mut self, len: usize) -> String {
        (0..len)
            .map(|_| char::from(b"0123456789abcdef"[self.below(16) as usize]))
            .collect()
    }
}

const WORDS: [&str; 24] = [
    "request",
    "completed",
    "upstream",
    "response",
    "handler",
    "session",
    "created",
    "cache",
    "lookup",
    "retry",
    "scheduled",
    "worker",
    "partition",
    "offset",
    "commit",
    "flush",
    "batch",
    "queue",
    "tenant",
    "token",
    "refresh",
    "payload",
    "decode",
    "stream",
];

/// Needles in the style of the slow searches; none occurs in the generated text.
const NEEDLES: [&str; 20] = [
    "Timeout",
    "error",
    "Exception",
    "connection refused",
    "failed to",
    "panic",
    "FATAL",
    "denied",
    "unauthorized",
    "deadline exceeded",
    "out of memory",
    "Traceback",
    "segfault",
    "unavailable",
    "rejected",
    "corrupt",
    "overflow",
    "StackTrace",
    "NullPointer",
    "broken pipe",
];

/// One application log line of exactly `len` bytes: timestamp, level, thread,
/// logger, key=value fields with ids and numbers, then free text.
fn log_line(rng: &mut Rng, len: usize) -> String {
    let mut line = format!(
        "2026-01-01T00:{:02}:{:02}.{:06}Z {} [http-nio-8080-exec-{}] com.example.svc.{}Service - \
         id={} user={} path=/api/v1/{}/{} status={} duration_ms={} upstream=10.{}.{}.{}:8080 \
         trace_id={} span_id={} msg=\"",
        rng.below(60),
        rng.below(60),
        rng.below(1_000_000),
        rng.pick(&["INFO", "WARN", "DEBUG"]),
        rng.below(64),
        rng.pick(&["Order", "User", "Billing", "Gateway"]),
        rng.hex(12),
        rng.below(100_000),
        rng.pick(&WORDS),
        rng.below(1_000_000),
        rng.pick(&["200", "204", "301", "404"]),
        rng.below(900),
        rng.below(255),
        rng.below(255),
        rng.below(255),
        rng.hex(32),
        rng.hex(16),
    );
    while line.len() < len {
        line.push_str(rng.pick(&WORDS));
        line.push(if rng.below(7) == 0 { '=' } else { ' ' });
        if rng.below(5) == 0 {
            line.push_str(&rng.below(100_000).to_string());
            line.push(' ');
        }
    }
    line.truncate(len - 1);
    line.push('"');
    line
}

const ROWS: usize = 8192;

/// `non_ascii` puts one two-byte character at a random position of every row.
fn body_batch(row_bytes: usize, non_ascii: bool) -> RecordBatch {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ row_bytes as u64);
    let rows = (0..ROWS)
        .map(|_| {
            let mut line = log_line(&mut rng, row_bytes);
            if non_ascii {
                let at = rng.below(line.len() as u64 - 2) as usize;
                line.replace_range(at..at + 2, "\u{e9}");
            }
            line
        })
        .collect::<Vec<_>>();
    assert!(rows.iter().all(|row| row.len() == row_bytes));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "body",
        DataType::Utf8View,
        true,
    )]));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(StringViewArray::from_iter_values(rows))],
    )
    .unwrap()
}

fn evaluate(expr: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> BooleanArray {
    let result = expr
        .evaluate(black_box(batch))
        .unwrap()
        .into_array(batch.num_rows())
        .unwrap();
    result.as_boolean().clone()
}

struct Measured {
    median: Duration,
    fastest: Duration,
    allocations: u64,
    allocated_bytes: u64,
}

impl Measured {
    fn rows_per_second(&self) -> f64 {
        ROWS as f64 / self.median.as_secs_f64()
    }
}

/// Times `before` and `after` in alternation and counts the allocations of
/// one evaluation of each.
fn measure(
    before: &Arc<dyn PhysicalExpr>,
    after: &Arc<dyn PhysicalExpr>,
    batch: &RecordBatch,
) -> [Measured; 2] {
    const ROUNDS: usize = 31;
    let sides = [before, after];
    let expected = evaluate(before, batch);
    assert_eq!(evaluate(after, batch), expected);
    let mut samples = [Vec::with_capacity(ROUNDS), Vec::with_capacity(ROUNDS)];
    for _ in 0..ROUNDS {
        for (side, samples) in sides.iter().zip(&mut samples) {
            let started = Instant::now();
            black_box(evaluate(side, batch));
            samples.push(started.elapsed());
        }
    }
    let mut measured = sides.iter().zip(samples).map(|(side, mut samples)| {
        samples.sort();
        ALLOCATIONS.set(0);
        ALLOCATED_BYTES.set(0);
        TRACK.set(true);
        let result = evaluate(side, batch);
        TRACK.set(false);
        assert_eq!(result, expected);
        Measured {
            median: samples[ROUNDS / 2],
            fastest: samples[0],
            allocations: ALLOCATIONS.get(),
            allocated_bytes: ALLOCATED_BYTES.get(),
        }
    });
    [measured.next().unwrap(), measured.next().unwrap()]
}

fn load_average() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .map(|load| load.trim().to_string())
        .unwrap_or_else(|error| format!("unavailable: {error}"))
}

#[test]
#[ignore = "microbenchmark: run with --release -- --ignored --nocapture --test-threads=1"]
fn str_match_ignore_case_microbench() {
    let base = Arc::new(ScalarUDF::from(BaseStrMatchIgnoreCase::new()));
    println!("load average at start: {}", load_average());
    for non_ascii in [false, true] {
        for row_bytes in [300, 2000] {
            let batch = body_batch(row_bytes, non_ascii);
            for arms in [1, 5, 20] {
                let condition = Condition::Or(
                    NEEDLES[..arms]
                        .iter()
                        .map(|needle| Condition::StrMatch("body".into(), (*needle).into(), false))
                        .collect(),
                );
                let after = condition.to_physical_expr(&batch.schema(), &[]).unwrap();
                let before = with_udf(after.clone(), &base);
                assert_eq!(evaluate(&after, &batch).true_count(), 0);
                let [before, after] = measure(&before, &after, &batch);
                println!(
                    "rows={ROWS} row_bytes={row_bytes} non_ascii_rows={non_ascii} arms={arms}"
                );
                for (side, measured) in [("before", &before), ("after ", &after)] {
                    println!(
                        "  {side}: {:>10.0} rows/s  median {:>9.1?}  fastest {:>9.1?}  \
                         allocations/batch {:>6}  allocated bytes/batch {:>10}",
                        measured.rows_per_second(),
                        measured.median,
                        measured.fastest,
                        measured.allocations,
                        measured.allocated_bytes,
                    );
                }
                println!(
                    "  speedup: {:.2}x (median), {:.2}x (fastest)",
                    before.median.as_secs_f64() / after.median.as_secs_f64(),
                    before.fastest.as_secs_f64() / after.fastest.as_secs_f64(),
                );
            }
        }
    }
    println!("load average at end: {}", load_average());
}
