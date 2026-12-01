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

//! Docs-column string equality over a ranged source: results against the
//! in-memory handle and against the rows the file was built from, and the
//! reads of the top-N that reach the source.

use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use arrow::{
    array::{ArrayRef, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema},
};
use bytes::Bytes;
use futures::future::BoxFuture;

use crate::{
    VixDocs, VixRangeSource, VixReadOperation, VixWriter, VixWriterOptions,
    docs_eq_ahead::EQ_AHEAD_MAX_BYTES, error::VixError, with_read_operation,
};

const NEVER: usize = usize::MAX;

/// Serves ranges of an in-memory object and records every batch that
/// reaches it. Batches from `fail_from` on fail; batch `cancel_at` cancels
/// the operation before it is served. A batch is served after one
/// suspension, so batches issued together are in flight together, as on a
/// real source.
struct RecordingSource {
    data: Bytes,
    batches: parking_lot::Mutex<Vec<Vec<Range<u64>>>>,
    in_flight: Arc<AtomicUsize>,
    /// Ordinals of the batches that arrived while none was in flight: each
    /// starts a round trip.
    round_starts: parking_lot::Mutex<Vec<usize>>,
    fail_from: AtomicUsize,
    fail_until: AtomicUsize,
    cancel_at: AtomicUsize,
    operation: Arc<TestOperation>,
}

impl VixRangeSource for RecordingSource {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }

    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let batch = self.fetch_many(vec![range]);
        Box::pin(async move { Ok(batch.await?.remove(0)) })
    }

    fn fetch_many(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        let ordinal = {
            let mut batches = self.batches.lock();
            batches.push(ranges.clone());
            batches.len() - 1
        };
        if self.in_flight.fetch_add(1, Ordering::SeqCst) == 0 {
            self.round_starts.lock().push(ordinal);
        }
        let in_flight = InFlight(Arc::clone(&self.in_flight));
        if ordinal >= self.cancel_at.load(Ordering::SeqCst) {
            self.operation.cancelled.store(true, Ordering::SeqCst);
        }
        let fails = ordinal >= self.fail_from.load(Ordering::SeqCst)
            && ordinal < self.fail_until.load(Ordering::SeqCst);
        let out: anyhow::Result<Vec<Bytes>> = if fails {
            Err(anyhow::anyhow!("injected read failure at batch {ordinal}"))
        } else {
            ranges
                .into_iter()
                .map(|range| {
                    anyhow::ensure!(
                        range.start <= range.end && range.end <= self.data.len() as u64,
                        "range {range:?} out of bounds"
                    );
                    Ok(self.data.slice(range.start as usize..range.end as usize))
                })
                .collect()
        };
        Box::pin(async move {
            let _in_flight = in_flight;
            let mut suspended = false;
            std::future::poll_fn(|cx| {
                if suspended {
                    std::task::Poll::Ready(())
                } else {
                    suspended = true;
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            })
            .await;
            out
        })
    }

    fn describe(&self) -> String {
        "docs-eq-recording".to_string()
    }
}

struct InFlight(Arc<AtomicUsize>);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Default)]
struct TestOperation {
    cancelled: AtomicBool,
    /// Largest reader ownership reported for admission.
    peak_owned: AtomicUsize,
    /// Decline every optional growth.
    refuse_growth: AtomicBool,
}

impl VixReadOperation for TestOperation {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
    fn check_memory(&self, owned: usize) -> crate::Result<()> {
        self.peak_owned.fetch_max(owned, Ordering::SeqCst);
        Ok(())
    }
    fn try_check_memory(&self, owned: usize) -> crate::Result<bool> {
        if self.refuse_growth.load(Ordering::SeqCst) {
            return Ok(false);
        }
        self.peak_owned.fetch_max(owned, Ordering::SeqCst);
        Ok(true)
    }
}

/// What reached the source while the evaluation (not the open) ran.
struct Reads {
    batches: Vec<Vec<Range<u64>>>,
    /// Round trips: batches that were not issued while another was in
    /// flight.
    rounds: usize,
    peak_owned: usize,
}

impl Reads {
    fn ranges(&self) -> Vec<Range<u64>> {
        let mut ranges: Vec<Range<u64>> = self
            .batches
            .iter()
            .flatten()
            .filter(|range| range.start < range.end)
            .cloned()
            .collect();
        ranges.sort_unstable_by_key(|range| (range.start, range.end));
        ranges
    }
    fn bytes(&self) -> u64 {
        self.ranges().iter().map(|r| r.end - r.start).sum()
    }
    /// No byte of the object was requested twice.
    fn disjoint(&self) -> bool {
        self.ranges()
            .windows(2)
            .all(|pair| pair[0].end <= pair[1].start)
    }
    fn largest_batch(&self) -> usize {
        self.batches.iter().map(Vec::len).max().unwrap_or(0)
    }
}

/// Open `data` over a recording source and run `work` under a read
/// operation. `arm` runs after the open with the number of batches the open
/// used, to inject failures relative to the evaluation's own batches.
fn ranged<T>(
    data: &Bytes,
    arm: impl FnOnce(&RecordingSource, usize),
    work: impl FnOnce(&VixDocs) -> T,
) -> (T, Reads) {
    let operation = Arc::new(TestOperation::default());
    let source = Arc::new(RecordingSource {
        data: data.clone(),
        batches: parking_lot::Mutex::new(Vec::new()),
        in_flight: Arc::new(AtomicUsize::new(0)),
        round_starts: parking_lot::Mutex::new(Vec::new()),
        fail_from: AtomicUsize::new(NEVER),
        fail_until: AtomicUsize::new(NEVER),
        cancel_at: AtomicUsize::new(NEVER),
        operation: Arc::clone(&operation),
    });
    let dyn_source: Arc<dyn VixRangeSource> = source.clone();
    let dyn_operation: Arc<dyn VixReadOperation> = operation.clone();
    let (out, opened) = with_read_operation(dyn_operation, || {
        let docs = VixDocs::open_ranged_data_only(dyn_source).expect("open ranged docs");
        let opened = source.batches.lock().len();
        // Ownership reported while the evaluation runs, not while opening.
        operation.peak_owned.store(0, Ordering::SeqCst);
        arm(&source, opened);
        (work(&docs), opened)
    });
    let batches = source.batches.lock()[opened..].to_vec();
    let rounds = source
        .round_starts
        .lock()
        .iter()
        .filter(|&&ordinal| ordinal >= opened)
        .count();
    (
        out,
        Reads {
            batches,
            rounds,
            peak_owned: operation.peak_owned.load(Ordering::SeqCst),
        },
    )
}

fn no_arm(_: &RecordingSource, _: usize) {}

struct Fixture {
    data: Bytes,
    /// `(timestamp, user)` per stored row.
    rows: Vec<(i64, String)>,
}

/// A long value unique to its row: the writer cuts a column into leaves of
/// about 1 MiB of values, so wide values give a column several leaves in a
/// file small enough for a unit test. The values grow with the row, so the
/// value ranges of two zones never overlap.
fn filler(row: usize) -> String {
    format!(
        "user-{:012}-{}",
        (row as u64).wrapping_mul(7919) % 1_000_000_007,
        "p".repeat(230)
    )
}

/// Like [`filler`], in no order: every zone holds values from the whole
/// range, so its statistics exclude nothing inside that range.
fn scattered_filler(row: usize) -> String {
    format!(
        "user-{:012}-{}",
        mix(row, 7) % 1_000_000_000_000,
        "p".repeat(230)
    )
}

fn mix(row: usize, salt: u64) -> u64 {
    let mut x = (row as u64 ^ salt).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 29;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^ (x >> 32)
}

/// A file of the given timestamp-descending regions (`(rows, base)`: the
/// region's timestamps fall from `base + rows / 2` to `base`, two rows per
/// value). `user` names the user of a row from `(region, index in region,
/// rows in region, row in file)`; other rows get a long unique value. The
/// `_source` text is incompressible and stored after the columns, so the
/// object tail an open fetches holds none of the column leaves.
fn fixture(
    regions: &[(usize, i64)],
    user: impl Fn(usize, usize, usize, usize) -> Option<&'static str>,
) -> Fixture {
    fixture_with(regions, filler, user)
}

/// [`fixture`] with the given value for the rows `user` does not name.
fn fixture_with(
    regions: &[(usize, i64)],
    filler: fn(usize) -> String,
    user: impl Fn(usize, usize, usize, usize) -> Option<&'static str>,
) -> Fixture {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("user_id", DataType::Utf8, true),
        Field::new("status", DataType::Int64, false),
    ]));
    let mut rows = Vec::new();
    for (region, &(count, base)) in regions.iter().enumerate() {
        for index in 0..count {
            let row = rows.len();
            let ts = base + ((count - index) / 2) as i64;
            let user = user(region, index, count, row)
                .map(str::to_string)
                .unwrap_or_else(|| filler(row));
            rows.push((ts, user));
        }
    }
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            concat_row_order: true,
            docs_chunk_bytes: 1,
            ..Default::default()
        },
        false,
    );
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.1.as_str()),
            )),
            Arc::new(Int64Array::from_iter_values(
                (0..rows.len()).map(|row| 200 + (row % 5) as i64),
            )),
        ],
    )
    .unwrap();
    let source = StringArray::from_iter_values((0..rows.len()).map(|row| {
        format!(
            "{{\"r\":\"{:016x}{:016x}{:016x}\"}}",
            mix(row, 1),
            mix(row, 2),
            mix(row, 3)
        )
    }));
    writer
        .push_batch_with_source(&batch, &source, None)
        .unwrap();
    let (data, _) = writer.finish().unwrap();
    Fixture {
        data: Bytes::from(data),
        rows,
    }
}

/// One region of 40,000 rows: `hot` fills the oldest 700 rows, `rare` is
/// spread over the whole file.
fn single_region() -> &'static Fixture {
    static FIXTURE: std::sync::LazyLock<Fixture> = std::sync::LazyLock::new(|| {
        fixture(&[(40_000, 2_000_000)], |_, index, count, _| {
            if index >= count - 700 {
                Some("hot")
            } else if index % 1777 == 3 {
                Some("rare")
            } else {
                None
            }
        })
    });
    &FIXTURE
}

const MULTI_REGIONS: [(usize, i64); 5] = [
    (20_000, 5_000),
    (9_000, 3_000),
    (5_000, 12_000),
    (300, 13_000),
    (1, 40_000),
];

/// Five regions with interleaved time ranges and equal timestamps inside
/// and across regions; three regions are longer than the first row window,
/// one is a single row. `hot` fills the oldest 600 rows of the first region
/// and the whole fourth one.
fn multi_region() -> &'static Fixture {
    static FIXTURE: std::sync::LazyLock<Fixture> = std::sync::LazyLock::new(|| {
        fixture(&MULTI_REGIONS, |region, index, count, row| {
            if (region == 0 && index >= count - 600) || region == 3 {
                Some("hot")
            } else if row % 613 == 7 {
                Some("rare")
            } else {
                None
            }
        })
    });
    &FIXTURE
}

/// A value the statistics of no zone exclude in a file of scattered
/// values: it sorts in the middle of them.
const MIDDLE: &str = "user-5";
/// Like [`MIDDLE`], and stored nowhere.
const MIDDLE_UNSTORED: &str = "user-6";

/// Two regions of 30,000 rows of scattered values; [`MIDDLE`] fills the
/// newest 300 and the oldest 700 rows of each.
fn dense_ends() -> &'static Fixture {
    static FIXTURE: std::sync::LazyLock<Fixture> = std::sync::LazyLock::new(|| {
        fixture_with(
            &[(30_000, 5_000), (30_000, 90_000)],
            scattered_filler,
            |_, index, count, _| (index < 300 || index >= count - 700).then_some(MIDDLE),
        )
    });
    &FIXTURE
}

/// A region of 90,000 rows of scattered values (about twenty predicate
/// leaves, more than eight first windows) and a second of ten rows.
fn long_region() -> &'static Fixture {
    static FIXTURE: std::sync::LazyLock<Fixture> = std::sync::LazyLock::new(|| {
        fixture_with(
            &[(90_000, 5_000), (10, 90_000)],
            scattered_filler,
            |_, _, _, _| None,
        )
    });
    &FIXTURE
}

fn multi_region_rows() -> Vec<Range<u64>> {
    let mut start = 0u64;
    MULTI_REGIONS
        .iter()
        .map(|&(rows, _)| {
            let region = start..start + rows as u64;
            start = region.end;
            region
        })
        .collect()
}

/// Stored nowhere and sorting below every stored value: the statistics of
/// every zone exclude it, so a scan reads no column leaf for it.
const EXCLUDED: &str = "absent";
/// Stored nowhere either, but between `rare` and the unique long values:
/// inside the value range of every zone, so nothing is pruned.
const UNSTORED: &str = "rarer";

fn in_clamp(ts: i64, clamp: Option<(i64, i64)>) -> bool {
    clamp.is_none_or(|(start, end)| ts >= start && ts < end)
}

/// Timestamps of the rows `user = needle` inside `clamp`, ascending.
fn matching_ts(fixture: &Fixture, needle: &str, clamp: Option<(i64, i64)>) -> Vec<i64> {
    let mut ts: Vec<i64> = fixture
        .rows
        .iter()
        .filter(|(ts, user)| user == needle && in_clamp(*ts, clamp))
        .map(|(ts, _)| *ts)
        .collect();
    ts.sort_unstable();
    ts
}

/// The top-N answers the SQL question whatever tie-break picked the rows:
/// its timestamps are the best `limit` of all matches, in order, and every
/// row it names is a distinct match carrying that timestamp.
fn assert_top_n_is_exact(
    fixture: &Fixture,
    needle: &str,
    clamp: Option<(i64, i64)>,
    limit: usize,
    ascend: bool,
    got: &[(i64, u32)],
    context: &str,
) {
    let mut expected = matching_ts(fixture, needle, clamp);
    if !ascend {
        expected.reverse();
    }
    expected.truncate(limit);
    let got_ts: Vec<i64> = got.iter().map(|(ts, _)| *ts).collect();
    assert_eq!(got_ts, expected, "timestamps of the top-N: {context}");
    let mut seen = std::collections::HashSet::new();
    for &(ts, row) in got {
        let (row_ts, user) = &fixture.rows[row as usize];
        assert!(
            *row_ts == ts && user == needle && seen.insert(row),
            "row {row} is not a distinct match at {ts}: {context}"
        );
    }
}

const HIST_WIDTH: u64 = 250;

fn histogram_of(
    fixture: &Fixture,
    needle: &str,
    clamp: Option<(i64, i64)>,
    origin: i64,
    buckets: usize,
) -> Vec<u64> {
    let mut counts = vec![0u64; buckets];
    for ts in matching_ts(fixture, needle, clamp) {
        let offset = ts - origin;
        if offset >= 0 && ((offset / HIST_WIDTH as i64) as usize) < buckets {
            counts[(offset / HIST_WIDTH as i64) as usize] += 1;
        }
    }
    counts
}

/// Every mode, value, clamp and limit: the ranged evaluation — with the
/// default read-ahead bound, with a bound far below the column size, and
/// without read-ahead — returns exactly what the in-memory handle returns,
/// and both answer the query the rows define.
fn assert_all_modes_exact(
    fixture: &Fixture,
    strip_regions: bool,
    expected_regions: Option<Vec<Range<u64>>>,
) {
    let data = if strip_regions {
        Bytes::from(
            crate::test_support::strip_property_for_tests(&fixture.data, "row_regions").unwrap(),
        )
    } else {
        fixture.data.clone()
    };
    let mem = VixDocs::open(data.clone()).unwrap();
    assert_eq!(mem.ts_desc_row_ranges(), expected_regions);
    let min_ts = fixture.rows.iter().map(|r| r.0).min().unwrap();
    let max_ts = fixture.rows.iter().map(|r| r.0).max().unwrap();
    let middle = min_ts + (max_ts - min_ts) / 2;
    let clamps = [
        None,
        Some((min_ts + 40, middle)),
        Some((middle, max_ts + 1)),
        Some((min_ts - 10, min_ts - 5)),
    ];
    let buckets = ((max_ts - min_ts) as u64 / HIST_WIDTH + 2) as usize;
    for needle in ["hot", "rare", EXCLUDED, UNSTORED] {
        for clamp in clamps {
            let context = format!("needle={needle} clamp={clamp:?} stripped={strip_regions}");
            let count = mem.eq_string_count("user_id", needle, clamp).unwrap();
            assert_eq!(
                count,
                Some(matching_ts(fixture, needle, clamp).len() as u64),
                "in-memory count: {context}"
            );
            let hist = mem
                .eq_string_histogram("user_id", needle, clamp, min_ts, HIST_WIDTH, buckets, 0)
                .unwrap();
            assert_eq!(
                hist,
                Some(histogram_of(fixture, needle, clamp, min_ts, buckets)),
                "in-memory histogram: {context}"
            );
            let shifted = mem
                .eq_string_histogram("user_id", needle, clamp, min_ts + 100, HIST_WIDTH, 3, 100)
                .unwrap();
            assert_eq!(
                shifted,
                Some(histogram_of(fixture, needle, clamp, min_ts, 3)),
                "in-memory shifted histogram: {context}"
            );
            let mut tops = Vec::new();
            for limit in [1usize, 500, 100_000] {
                for ascend in [true, false] {
                    let top = mem
                        .eq_string_top_n("user_id", needle, clamp, limit, ascend)
                        .unwrap()
                        .expect("a string column is servable");
                    assert_top_n_is_exact(
                        fixture,
                        needle,
                        clamp,
                        limit,
                        ascend,
                        &top,
                        &format!("{context} limit={limit} ascend={ascend}"),
                    );
                    tops.push((limit, ascend, top));
                }
            }
            for max_ahead in [EQ_AHEAD_MAX_BYTES, 96 * 1024, 0] {
                let context = format!("{context} max_ahead={max_ahead}");
                let ((), _) = ranged(&data, no_arm, |docs| {
                    assert_eq!(
                        docs.eq_string_count("user_id", needle, clamp).unwrap(),
                        count,
                        "count: {context}"
                    );
                    assert_eq!(
                        docs.eq_string_histogram(
                            "user_id", needle, clamp, min_ts, HIST_WIDTH, buckets, 0,
                        )
                        .unwrap(),
                        hist,
                        "histogram: {context}"
                    );
                    assert_eq!(
                        docs.eq_string_histogram(
                            "user_id",
                            needle,
                            clamp,
                            min_ts + 100,
                            HIST_WIDTH,
                            3,
                            100,
                        )
                        .unwrap(),
                        shifted,
                        "shifted histogram: {context}"
                    );
                    for (limit, ascend, top) in &tops {
                        assert_eq!(
                            docs.eq_string_top_n_ahead(
                                "user_id", needle, clamp, *limit, *ascend, max_ahead,
                            )
                            .unwrap()
                            .as_ref(),
                            Some(top),
                            "top-N limit={limit} ascend={ascend}: {context}"
                        );
                    }
                });
            }
        }
    }
}

#[test]
fn ranged_equality_is_exact_on_one_region() {
    #[allow(clippy::single_range_in_vec_init)]
    let whole_file = vec![0..40_000];
    assert_all_modes_exact(single_region(), false, Some(whole_file));
}

#[test]
fn ranged_equality_is_exact_across_regions() {
    assert_all_modes_exact(multi_region(), false, Some(multi_region_rows()));
}

#[test]
fn ranged_equality_is_exact_without_an_order_proof() {
    assert_all_modes_exact(multi_region(), true, None);
}

/// The ascending lookup of a value spread thinly over a region: every byte
/// is requested once, in a few batches, however many row windows the walk
/// takes; without read-ahead the same lookup re-requests bytes and takes a
/// batch per read.
#[test]
fn ascending_sparse_lookup_requests_each_byte_once_in_few_batches() {
    for (fixture, max_batches) in [(single_region(), 3), (multi_region(), 2)] {
        let (rows, reads) = ranged(&fixture.data, no_arm, |docs| {
            docs.eq_string_top_n("user_id", "rare", None, 500, true)
                .unwrap()
                .unwrap()
        });
        assert_eq!(rows.len(), matching_ts(fixture, "rare", None).len());
        assert!(reads.disjoint(), "a byte was requested twice");
        assert!(
            reads.batches.len() <= max_batches,
            "{} batches for a sparse ascending lookup",
            reads.batches.len()
        );
        assert!(reads.largest_batch() >= 4, "leaves must travel together");
        let (serial_rows, serial) = ranged(&fixture.data, no_arm, |docs| {
            docs.eq_string_top_n_ahead("user_id", "rare", None, 500, true, 0)
                .unwrap()
                .unwrap()
        });
        assert_eq!(serial_rows, rows);
        assert!(
            serial.batches.len() > 2 * reads.batches.len()
                && serial.largest_batch() == 1
                && !serial.disjoint(),
            "the walk without read-ahead reads one range per round trip and re-reads leaves \
             ({} batches)",
            serial.batches.len()
        );
        assert!(reads.bytes() < serial.bytes());
    }
}

/// A value dense at the old end of the region, which the statistics exclude
/// everywhere else, is found in the first row window: one batch, a fraction
/// of the columns, and no more bytes than the walk without read-ahead
/// requests.
#[test]
fn ascending_dense_lookup_stops_after_the_first_window() {
    let fixture = single_region();
    let (rows, reads) = ranged(&fixture.data, no_arm, |docs| {
        docs.eq_string_top_n("user_id", "hot", None, 500, true)
            .unwrap()
            .unwrap()
    });
    assert_eq!(rows.len(), 500);
    assert_eq!(reads.batches.len(), 1);
    let (_, serial) = ranged(&fixture.data, no_arm, |docs| {
        docs.eq_string_top_n_ahead("user_id", "hot", None, 500, true, 0)
            .unwrap()
            .unwrap()
    });
    assert!(
        reads.bytes() <= serial.bytes(),
        "read-ahead fetched {} bytes, the serial walk {}",
        reads.bytes(),
        serial.bytes()
    );
    let (_, whole) = ranged(&fixture.data, no_arm, |docs| {
        docs.eq_string_top_n("user_id", UNSTORED, None, 500, true)
            .unwrap()
            .unwrap()
    });
    assert!(
        reads.bytes() * 4 < whole.bytes(),
        "the dense lookup read {} of {} column bytes",
        reads.bytes(),
        whole.bytes()
    );
}

/// The early stop is the walk's own, not the statistics': a value no zone
/// excludes, dense at both ends of every region, is answered from the first
/// row window of each region in either direction: one batch, a fraction of
/// what a value found nowhere reads, and no more bytes than the walk
/// without read-ahead requests.
#[test]
fn dense_lookups_stop_after_the_first_window_of_every_region() {
    let fixture = dense_ends();
    let (_, whole) = ranged(&fixture.data, no_arm, |docs| {
        docs.eq_string_top_n("user_id", MIDDLE_UNSTORED, None, 500, true)
            .unwrap()
            .unwrap()
    });
    for (ascend, limit) in [(true, 500), (false, 100)] {
        let (rows, reads) = ranged(&fixture.data, no_arm, |docs| {
            docs.eq_string_top_n("user_id", MIDDLE, None, limit, ascend)
                .unwrap()
                .unwrap()
        });
        let context = format!("ascend={ascend}");
        assert_top_n_is_exact(fixture, MIDDLE, None, limit, ascend, &rows, &context);
        assert_eq!(rows.len(), limit, "{context}");
        assert_eq!(reads.batches.len(), 1, "{context}");
        assert!(reads.disjoint(), "{context}");
        assert!(
            reads.bytes() * 2 < whole.bytes(),
            "{context}: the dense lookup read {} of {} column bytes",
            reads.bytes(),
            whole.bytes()
        );
        let (serial_rows, serial) = ranged(&fixture.data, no_arm, |docs| {
            docs.eq_string_top_n_ahead("user_id", MIDDLE, None, limit, ascend, 0)
                .unwrap()
                .unwrap()
        });
        assert_eq!(rows, serial_rows, "{context}");
        assert!(
            reads.bytes() <= serial.bytes(),
            "{context}: read-ahead fetched {} bytes, the serial walk {}",
            reads.bytes(),
            serial.bytes()
        );
    }
}

/// A lookup that finds nothing reaches the whole of a long region in few
/// round trips, and reads no byte twice. The zone statistics, which every
/// scan and the planning read, travel first and once. Descending, the rest
/// of the region follows the first window (the scan this replaces read the
/// region whole): two more round trips. Ascending, the window grows
/// eightfold: three more. A step larger than one batch still is one round
/// trip: its batches are issued together.
#[test]
fn a_lookup_without_matches_reaches_a_long_region_in_few_round_trips() {
    let fixture = long_region();
    for (ascend, rounds) in [(false, 3), (true, 4)] {
        let context = format!("ascend={ascend}");
        let (rows, reads) = ranged(&fixture.data, no_arm, |docs| {
            docs.eq_string_top_n("user_id", MIDDLE_UNSTORED, None, 500, ascend)
                .unwrap()
                .unwrap()
        });
        assert!(rows.is_empty(), "{context}");
        assert!(reads.disjoint(), "{context}");
        assert_eq!(reads.rounds, rounds, "{context}");
        assert_eq!(reads.batches.len(), rounds, "{context}");
        assert_eq!(reads.batches[0].len(), 1, "{context}: the statistics");
        // A bound of 1 MiB holds both columns and makes a batch 256 KiB.
        let (rows, small) = ranged(&fixture.data, no_arm, |docs| {
            docs.eq_string_top_n_ahead("user_id", MIDDLE_UNSTORED, None, 500, ascend, 1 << 20)
                .unwrap()
                .unwrap()
        });
        assert!(rows.is_empty(), "{context}");
        assert_eq!(small.ranges(), reads.ranges(), "{context}");
        assert_eq!(small.rounds, rounds, "{context}");
        assert!(
            small.batches.len() > rounds,
            "{context}: {} batches",
            small.batches.len()
        );
        // The scans on their own read the statistics once each and wait
        // for every read.
        let (rows, serial) = ranged(&fixture.data, no_arm, |docs| {
            docs.eq_string_top_n_ahead("user_id", MIDDLE_UNSTORED, None, 500, ascend, 0)
                .unwrap()
                .unwrap()
        });
        assert!(rows.is_empty(), "{context}");
        assert!(!serial.disjoint(), "{context}");
        assert!(
            serial.rounds > rounds && serial.bytes() > reads.bytes(),
            "{context}: {} round trips and {} bytes without read-ahead, {} and {} with",
            serial.rounds,
            serial.bytes(),
            reads.rounds,
            reads.bytes()
        );
    }
}

/// The descending lookup over several regions reads each byte once, in a
/// few batches, and stops per region as soon as `limit` matches are known.
#[test]
fn descending_lookup_over_regions_travels_in_batches() {
    let fixture = multi_region();
    let (rows, reads) = ranged(&fixture.data, no_arm, |docs| {
        docs.eq_string_top_n("user_id", "rare", None, 500, false)
            .unwrap()
            .unwrap()
    });
    assert_eq!(rows.len(), matching_ts(fixture, "rare", None).len());
    assert!(reads.disjoint());
    assert!(reads.batches.len() <= 2, "{} batches", reads.batches.len());
    // `hot` fills the fourth region and nothing newer than the oldest 600
    // rows of the first: each region stops at its own limit.
    let (rows, dense) = ranged(&fixture.data, no_arm, |docs| {
        docs.eq_string_top_n("user_id", "hot", None, 100, false)
            .unwrap()
            .unwrap()
    });
    assert_eq!(rows.len(), 100);
    assert!(dense.disjoint());
    let (_, serial) = ranged(&fixture.data, no_arm, |docs| {
        docs.eq_string_top_n_ahead("user_id", "hot", None, 100, false, 0)
            .unwrap()
            .unwrap()
    });
    assert!(
        dense.bytes() <= serial.bytes(),
        "read-ahead fetched {} bytes, the serial scans {}",
        dense.bytes(),
        serial.bytes()
    );
}

/// A scan reads no column leaf where the zone statistics exclude the value;
/// the read-ahead must not fetch one either. A value below every stored one
/// costs no read at all, with or without read-ahead, in either direction.
#[test]
fn a_value_the_statistics_exclude_is_not_read_ahead() {
    for fixture in [single_region(), multi_region()] {
        for ascend in [true, false] {
            for max_ahead in [EQ_AHEAD_MAX_BYTES, 0] {
                let (rows, reads) = ranged(&fixture.data, no_arm, |docs| {
                    docs.eq_string_top_n_ahead("user_id", EXCLUDED, None, 500, ascend, max_ahead)
                        .unwrap()
                        .unwrap()
                });
                assert!(rows.is_empty());
                assert!(
                    reads.batches.is_empty(),
                    "ascend={ascend} max_ahead={max_ahead}: {} batches for an excluded value",
                    reads.batches.len()
                );
            }
        }
    }
    // The same value range holds an unstored value in every zone: then the
    // whole predicate column is read, once.
    let (rows, reads) = ranged(&multi_region().data, no_arm, |docs| {
        docs.eq_string_top_n("user_id", UNSTORED, None, 500, true)
            .unwrap()
            .unwrap()
    });
    assert!(rows.is_empty());
    assert!(!reads.batches.is_empty() && reads.disjoint());
}

/// A bound below the column size cuts the evaluation into consecutive
/// windows: more batches, none above the bound, the same answer, and the
/// bytes held ahead stay within the bound (the ownership reported for
/// admission grows by a small multiple of it).
#[test]
fn read_ahead_bound_caps_what_is_held() {
    let fixture = single_region();
    let run = |max_ahead: usize| {
        ranged(&fixture.data, no_arm, |docs| {
            docs.eq_string_top_n_ahead("user_id", "rare", None, 500, true, max_ahead)
                .unwrap()
                .unwrap()
        })
    };
    let (unbounded_out, unbounded) = run(EQ_AHEAD_MAX_BYTES);
    let largest_leaf = unbounded
        .ranges()
        .iter()
        .map(|range| range.end - range.start)
        .max()
        .unwrap() as usize;
    let bound = 2 * largest_leaf + 4096;
    let (bounded_out, bounded) = run(bound);
    let (serial_out, serial) = run(0);
    assert_eq!(bounded_out, unbounded_out);
    assert_eq!(serial_out, unbounded_out);
    let largest_batch_bytes = |reads: &Reads| {
        reads
            .batches
            .iter()
            .map(|batch| batch.iter().map(|r| r.end - r.start).sum::<u64>())
            .max()
            .unwrap()
    };
    assert!(
        largest_batch_bytes(&unbounded) > 2 * bound as u64,
        "the fixture must not fit the bound"
    );
    assert!(bounded.batches.len() > unbounded.batches.len());
    assert!(
        largest_batch_bytes(&bounded) <= bound as u64,
        "a batch of {} bytes under a bound of {bound}",
        largest_batch_bytes(&bounded)
    );
    let growth = bounded.peak_owned.saturating_sub(serial.peak_owned);
    assert!(
        growth <= 4 * bound,
        "ownership grew by {growth} bytes under a bound of {bound}"
    );
    assert!(unbounded.peak_owned > bounded.peak_owned);
}

/// When the operation's memory admission declines the growth, nothing is
/// read ahead and the answer is unchanged; a descending lookup then reads
/// exactly what it reads without read-ahead (one scan per region).
#[test]
fn declined_admission_reads_through_the_scan() {
    let fixture = multi_region();
    let expected = VixDocs::open(fixture.data.clone())
        .unwrap()
        .eq_string_top_n("user_id", "rare", None, 500, true)
        .unwrap();
    let operation = Arc::new(TestOperation::default());
    operation.refuse_growth.store(true, Ordering::SeqCst);
    let source = Arc::new(RecordingSource {
        data: fixture.data.clone(),
        batches: parking_lot::Mutex::new(Vec::new()),
        in_flight: Arc::new(AtomicUsize::new(0)),
        round_starts: parking_lot::Mutex::new(Vec::new()),
        fail_from: AtomicUsize::new(NEVER),
        fail_until: AtomicUsize::new(NEVER),
        cancel_at: AtomicUsize::new(NEVER),
        operation: Arc::clone(&operation),
    });
    let dyn_source: Arc<dyn VixRangeSource> = source.clone();
    let dyn_operation: Arc<dyn VixReadOperation> = operation;
    let (got, count, opened, before_descending, descending) =
        with_read_operation(dyn_operation, || {
            let docs = VixDocs::open_ranged_data_only(dyn_source).unwrap();
            let opened = source.batches.lock().len();
            let got = docs
                .eq_string_top_n("user_id", "rare", None, 500, true)
                .unwrap();
            let count = docs.eq_string_count("user_id", "rare", None).unwrap();
            let before_descending = source.batches.lock().len();
            let descending = docs
                .eq_string_top_n("user_id", "rare", None, 500, false)
                .unwrap();
            (got, count, opened, before_descending, descending)
        });
    assert_eq!(got, expected);
    assert_eq!(count, Some(matching_ts(fixture, "rare", None).len() as u64));
    let batches = source.batches.lock().clone();
    assert!(
        batches.len() > opened && batches[opened..].iter().all(|batch| batch.len() == 1),
        "a declined read-ahead must not fetch a batch"
    );
    let (plain_descending, plain) = ranged(&fixture.data, no_arm, |docs| {
        docs.eq_string_top_n_ahead("user_id", "rare", None, 500, false, 0)
            .unwrap()
    });
    assert_eq!(descending, plain_descending);
    assert_eq!(batches[before_descending..], plain.batches[..]);
}

type Evaluation = fn(&VixDocs, usize) -> anyhow::Result<()>;

fn evaluations() -> [(&'static str, Evaluation); 4] {
    [
        ("ascending", |docs, ahead| {
            docs.eq_string_top_n_ahead("user_id", "rare", None, 500, true, ahead)
                .map(drop)
        }),
        ("descending", |docs, ahead| {
            docs.eq_string_top_n_ahead("user_id", "rare", None, 500, false, ahead)
                .map(drop)
        }),
        ("count", |docs, _| {
            docs.eq_string_count("user_id", "rare", None).map(drop)
        }),
        ("histogram", |docs, _| {
            docs.eq_string_histogram("user_id", "rare", None, 0, 1_000, 64, 0)
                .map(drop)
        }),
    ]
}

/// A source that keeps failing fails the evaluation, with or without
/// read-ahead, whether the failure starts at its first read or at a later
/// one (the ascending lookup of this file takes a second batch).
#[test]
fn a_failing_source_fails_the_evaluation() {
    let fixture = multi_region();
    for (name, evaluate) in evaluations() {
        for max_ahead in [EQ_AHEAD_MAX_BYTES, 0] {
            for after in [0usize, 1] {
                if after > 0 && name != "ascending" {
                    continue;
                }
                let (result, _) = ranged(
                    &fixture.data,
                    |source, opened| source.fail_from.store(opened + after, Ordering::SeqCst),
                    |docs| evaluate(docs, max_ahead),
                );
                let error = result.expect_err("a failing source must fail the evaluation");
                assert!(
                    format!("{error:#}").contains("injected read failure"),
                    "{name} max_ahead={max_ahead} after={after}: {error:#}"
                );
            }
        }
    }
}

/// A read-ahead batch that fails once is not a new way to fail: the scans
/// read the ranges themselves and the answer is unchanged.
#[test]
fn a_failed_read_ahead_batch_falls_back_to_the_scan() {
    let fixture = multi_region();
    let expected = VixDocs::open(fixture.data.clone())
        .unwrap()
        .eq_string_top_n("user_id", "rare", None, 500, true)
        .unwrap();
    let (got, reads) = ranged(
        &fixture.data,
        |source, opened| {
            source.fail_from.store(opened, Ordering::SeqCst);
            source.fail_until.store(opened + 1, Ordering::SeqCst);
        },
        |docs| {
            docs.eq_string_top_n("user_id", "rare", None, 500, true)
                .unwrap()
        },
    );
    assert_eq!(got, expected);
    assert!(
        reads.batches.len() > 3 && reads.batches[1..].iter().all(|batch| batch.len() == 1),
        "the scans must have read on their own"
    );
}

fn is_cancelled(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|cause| matches!(cause.downcast_ref::<VixError>(), Some(VixError::Cancelled)))
}

/// Cancellation that arrives while the evaluation reads ends it with the
/// cancellation error, with and without read-ahead.
#[test]
fn cancellation_during_the_reads_ends_the_evaluation() {
    let fixture = multi_region();
    for (name, evaluate) in evaluations() {
        for max_ahead in [EQ_AHEAD_MAX_BYTES, 0] {
            let (result, reads) = ranged(
                &fixture.data,
                |source, opened| source.cancel_at.store(opened, Ordering::SeqCst),
                |docs| evaluate(docs, max_ahead),
            );
            let error = result.expect_err("a cancelled evaluation must not answer");
            assert!(
                is_cancelled(&error),
                "{name} max_ahead={max_ahead}: {error:#}"
            );
            assert!(
                reads.batches.len() <= 2,
                "{name} max_ahead={max_ahead}: {} batches after cancellation",
                reads.batches.len()
            );
        }
    }
}

/// Columns the evaluation cannot serve, a zero limit and an empty file are
/// answered without a read, like the in-memory handle answers them.
#[test]
fn unservable_and_empty_inputs_read_nothing() {
    let fixture = multi_region();
    let ((), reads) = ranged(&fixture.data, no_arm, |docs| {
        assert_eq!(
            docs.eq_string_top_n("missing", "rare", None, 5, true)
                .unwrap(),
            None
        );
        assert_eq!(
            docs.eq_string_top_n("status", "200", None, 5, false)
                .unwrap(),
            None
        );
        assert_eq!(docs.eq_string_count("status", "200", None).unwrap(), None);
        assert_eq!(
            docs.eq_string_histogram("missing", "x", None, 0, 10, 4, 0)
                .unwrap(),
            None
        );
        assert_eq!(
            docs.eq_string_top_n("user_id", "hot", None, 0, true)
                .unwrap(),
            Some(Vec::new())
        );
        assert_eq!(
            docs.eq_string_histogram("user_id", "hot", None, 0, 10, 0, 0)
                .unwrap(),
            Some(Vec::new())
        );
    });
    assert!(reads.batches.is_empty(), "{} batches", reads.batches.len());

    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("user_id", DataType::Utf8, true),
    ]));
    let writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
    let (data, _) = writer.finish().unwrap();
    let data = Bytes::from(data);
    let mem = VixDocs::open(data.clone()).unwrap();
    let ((), reads) = ranged(&data, no_arm, |docs| {
        for ascend in [true, false] {
            assert_eq!(
                docs.eq_string_top_n("user_id", "hot", None, 5, ascend)
                    .unwrap(),
                mem.eq_string_top_n("user_id", "hot", None, 5, ascend)
                    .unwrap()
            );
        }
        assert_eq!(
            docs.eq_string_count("user_id", "hot", Some((1, 9)))
                .unwrap(),
            mem.eq_string_count("user_id", "hot", Some((1, 9))).unwrap()
        );
        assert_eq!(
            docs.eq_string_histogram("user_id", "hot", None, 0, 10, 4, 0)
                .unwrap(),
            mem.eq_string_histogram("user_id", "hot", None, 0, 10, 4, 0)
                .unwrap()
        );
    });
    assert!(reads.batches.is_empty(), "{} batches", reads.batches.len());
}
