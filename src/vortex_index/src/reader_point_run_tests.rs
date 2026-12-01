// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! The merged OR point run (`VixReader::union_point_run`): the bitmap of an
//! IN list or an OR of tokens must equal the per-leaf evaluation it replaces
//! for every mix of present, absent, duplicated and overlapping values; the
//! reads per file must stop growing with the number of values; every wave
//! of terms chunks or plist records must be bounded and reserved in the
//! reader memory, and a declined reservation or malformed data must end in
//! the per-leaf evaluation.

use std::collections::BTreeSet;

use arrow::datatypes::Schema;
use futures::future::BoxFuture;
use rand::{RngExt, SeedableRng, rngs::StdRng};

use super::*;

const ROWS: usize = 120_000;
const PLIST_MIN_DOCS: u32 = 64;
/// Sidecar eager tail small enough that neither the terms table nor a plist
/// record is tail-resident, so every read of either is observable.
const INDEX_TAIL: u64 = 4 * 1024;
/// `frequent-NNN` values of `svc`: ~1,000 rows each, out-of-row postings.
const FREQUENT: usize = 120;
/// `rare-NN` values of `svc`: three rows each, inline postings.
const RARE: usize = 40;
/// `id-NNNNN` values of `id`: two rows each, inline postings spread over the
/// field's whole ordinal span.
const IDS: usize = ROWS / 2;

/// Records every `fetch_many` call (one entry per round trip).
struct LoggedSource {
    bytes: Bytes,
    calls: Mutex<Vec<Vec<Range<u64>>>>,
}

impl LoggedSource {
    fn new(bytes: Bytes) -> Arc<Self> {
        Arc::new(Self {
            bytes,
            calls: Mutex::new(Vec::new()),
        })
    }

    /// Calls touching `blob`, each reduced to its ranges inside the blob.
    fn calls_in(&self, blob: &Range<u64>) -> Vec<Vec<Range<u64>>> {
        self.calls
            .lock()
            .iter()
            .filter_map(|call| {
                let ranges: Vec<Range<u64>> = call
                    .iter()
                    .filter(|range| range.start < blob.end && range.end > blob.start)
                    .cloned()
                    .collect();
                (!ranges.is_empty()).then_some(ranges)
            })
            .collect()
    }
}

impl VixRangeSource for LoggedSource {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let many = self.fetch_many(vec![range]);
        Box::pin(async move { Ok(many.await?.remove(0)) })
    }

    fn fetch_many(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        self.calls.lock().push(ranges.clone());
        let out: Vec<Bytes> = ranges
            .iter()
            .map(|range| self.bytes.slice(range.start as usize..range.end as usize))
            .collect();
        Box::pin(async move { Ok(out) })
    }
}

struct Fixture {
    data: Bytes,
    index: Bytes,
    terms: Range<u64>,
    /// Absent when the file was written without out-of-row postings.
    plist: Option<Range<u64>>,
    /// The `svc` value of every row: the ground truth of an IN list.
    svc: Vec<String>,
}

fn blob_range(index: &Bytes, tag: &str) -> Option<Range<u64>> {
    puffin::reader::parse_puffin_footer_from_bytes(index)
        .unwrap()
        .blobs
        .iter()
        .find(|blob| {
            blob.properties
                .get("blob_tag")
                .is_some_and(|value| value == tag)
        })
        .map(|blob| blob.get_offset(None))
}

/// The fixture written with out-of-row postings (`plist`) or with every
/// cell inline, built once per test binary.
fn fixture(plist: bool) -> &'static Fixture {
    static PLIST: OnceLock<Fixture> = OnceLock::new();
    static INLINE: OnceLock<Fixture> = OnceLock::new();
    if plist {
        PLIST.get_or_init(|| build(PLIST_MIN_DOCS, 128 * 1024))
    } else {
        INLINE.get_or_init(|| build(0, 128 * 1024))
    }
}

/// Every cell inline and the terms table in small chunks: the ids span
/// more than a dozen chunks, each well above the gap a scan coalesces.
fn chunked_fixture() -> &'static Fixture {
    static CHUNKED: OnceLock<Fixture> = OnceLock::new();
    CHUNKED.get_or_init(|| build(0, 16 * 1024))
}

/// `every` is in each row of `log` (dense-elided there); `alpha` / `beta` /
/// `gamma` are long lists in `log`, `alpha` a shorter one in `extra`; the
/// `wNNN` tokens are mid-size in `log` and rare in `extra`. `zz` holds one
/// term per row and is the LAST field of the field-major terms table, so
/// the footer window an open retains (256 KiB) covers none of the chunks of
/// the fields under test: every terms read of theirs reaches the source.
fn build(plist_min_docs: u32, postings_chunk_bytes: usize) -> Fixture {
    let mut rng = StdRng::seed_from_u64(0x0b47c4);
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("svc", DataType::Utf8, false),
        Field::new("id", DataType::Utf8, false),
        Field::new("log", DataType::Utf8, false),
        Field::new("extra", DataType::Utf8, false),
        Field::new("zz", DataType::Utf8, false),
    ]));
    let mut svc = Vec::with_capacity(ROWS);
    let mut id = Vec::with_capacity(ROWS);
    let mut log = Vec::with_capacity(ROWS);
    let mut extra = Vec::with_capacity(ROWS);
    let mut filler = Vec::with_capacity(ROWS);
    for row in 0..ROWS {
        filler.push(format!("z{row:06}"));
        svc.push(if row % 997 < 3 && row / 997 < RARE {
            format!("rare-{:02}", row / 997)
        } else {
            format!("frequent-{:03}", rng.random_range(0..FREQUENT))
        });
        id.push(format!("id-{:05}", row / 2));
        let mut line = format!("every w{:03}", rng.random_range(0..300));
        if rng.random::<f64>() < 0.60 {
            line.push_str(" alpha");
        }
        if rng.random::<f64>() < 0.40 {
            line.push_str(" beta");
        }
        if rng.random::<f64>() < 0.05 {
            line.push_str(" gamma");
        }
        if row % 9_973 == 17 {
            line.push_str(" needle");
        }
        log.push(line);
        extra.push(if rng.random::<f64>() < 0.02 {
            format!("alpha w{:03}", rng.random_range(0..300))
        } else {
            format!("x{}", rng.random_range(10..20))
        });
    }
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..ROWS as i64).map(|row| 1_790_000_000_000_000 - row * 1_000),
            )),
            Arc::new(StringArray::from(svc.clone())),
            Arc::new(StringArray::from(id)),
            Arc::new(StringArray::from(log)),
            Arc::new(StringArray::from(extra)),
            Arc::new(StringArray::from(filler)),
        ],
    )
    .unwrap();
    let mut writer = crate::VixWriter::new(
        &schema,
        crate::VixWriterOptions {
            fts_field_names: vec!["log".to_string(), "extra".to_string()],
            postings_plist_min_docs: plist_min_docs,
            postings_chunk_bytes,
            ..Default::default()
        },
        false,
    );
    writer
        .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; ROWS]), None)
        .unwrap();
    let (data, index) = writer.finish().unwrap();
    let index = Bytes::from(index.unwrap());
    Fixture {
        data: Bytes::from(data),
        terms: blob_range(&index, crate::container::BLOB_TAG_TERMS).unwrap(),
        plist: blob_range(&index, crate::container::BLOB_TAG_PLIST),
        index,
        svc,
    }
}

fn open_memory(fixture: &Fixture, wave_max: Option<u64>) -> VixReader {
    let mut reader =
        VixReader::open_with_index(fixture.data.clone(), Some(fixture.index.clone())).unwrap();
    if let Some(bytes) = wave_max {
        reader.set_point_run_wave_max_bytes(bytes);
    }
    reader
}

/// A reader that has read nothing but its open.
fn open_cold(fixture: &Fixture, wave_max: Option<u64>) -> (VixReader, Arc<LoggedSource>) {
    let data = LoggedSource::new(fixture.data.clone());
    let index = LoggedSource::new(fixture.index.clone());
    let mut reader =
        VixReader::open_ranged_with_index_tail(data, Some(index.clone()), INDEX_TAIL).unwrap();
    if let Some(bytes) = wave_max {
        reader.set_point_run_wave_max_bytes(bytes);
    }
    index.calls.lock().clear();
    (reader, index)
}

/// `wave_max`: `None` keeps the default bound, `Some(0)` is the per-leaf
/// evaluation.
fn open_ranged(fixture: &Fixture, wave_max: Option<u64>) -> (VixReader, Arc<LoggedSource>) {
    let (reader, index) = open_cold(fixture, wave_max);
    // Open the terms table once: the footer read of its first scan (256 KiB,
    // retained by the reader) is a one-off per file, identical in both
    // evaluations, and must count neither as a read nor as memory of a run.
    assert_eq!(
        reader
            .eval(&exact("zz", "z000000"))
            .unwrap()
            .count_set_bits(),
        1
    );
    index.calls.lock().clear();
    (reader, index)
}

fn exact(field: &str, value: &str) -> VixQuery {
    VixQuery::Exact {
        field: field.to_string(),
        token: value.as_bytes().to_vec(),
    }
}

fn token(token: &str) -> VixQuery {
    VixQuery::TokenAnyField {
        token: token.as_bytes().to_vec(),
    }
}

fn fulltext(fields: &[&str], query: VixQuery) -> VixQuery {
    VixQuery::FullText {
        fields: fields.iter().map(|field| field.to_string()).collect(),
        query: Box::new(query),
    }
}

fn in_list(field: &str, values: &[String]) -> VixQuery {
    VixQuery::Or(values.iter().map(|value| exact(field, value)).collect())
}

fn rows_of(bits: &BooleanBuffer) -> BTreeSet<usize> {
    bits.set_indices().collect()
}

fn bytes_of(calls: &[Vec<Range<u64>>]) -> u64 {
    calls
        .iter()
        .flatten()
        .map(|range| range.end - range.start)
        .sum()
}

fn distinct_ranges(calls: &[Vec<Range<u64>>]) -> BTreeSet<(u64, u64)> {
    calls
        .iter()
        .flatten()
        .map(|range| (range.start, range.end))
        .collect()
}

/// `count` values of `svc` drawn from the frequent (out-of-row), rare
/// (inline) and absent pools, with repeats.
fn random_svc_values(rng: &mut StdRng, count: usize) -> Vec<String> {
    let mut values: Vec<String> = Vec::with_capacity(count);
    for _ in 0..count {
        let value = match rng.random_range(0..10) {
            0..=4 => format!("frequent-{:03}", rng.random_range(0..FREQUENT)),
            5..=6 => format!("rare-{:02}", rng.random_range(0..RARE)),
            7..=8 => format!("missing-{:03}", rng.random_range(0..50)),
            _ if !values.is_empty() => values[rng.random_range(0..values.len())].clone(),
            _ => "frequent-000".to_string(),
        };
        values.push(value);
    }
    values
}

fn random_ids(rng: &mut StdRng, count: usize) -> Vec<String> {
    (0..count)
        .map(|_| match rng.random_range(0..8) {
            // absent: beyond the last id
            0 => format!("id-{:05}", IDS + rng.random_range(0..100)),
            _ => format!("id-{:05}", rng.random_range(0..IDS)),
        })
        .collect()
}

fn random_tokens(rng: &mut StdRng, count: usize, dense: bool) -> Vec<VixQuery> {
    (0..count)
        .map(|_| match rng.random_range(0..10) {
            0 => token("alpha"),
            1 => token("beta"),
            2 => token("gamma"),
            3 => token("needle"),
            4 => token("zzzabsent"),
            5 if dense => token("every"),
            6 => token(&format!("x{}", rng.random_range(10..20))),
            _ => token(&format!("w{:03}", rng.random_range(0..300))),
        })
        .collect()
}

/// One query per round, cycling through the shapes that reach the OR point
/// run: an IN list on a field with out-of-row and inline postings, an IN
/// list of rare ids, token runs (scoped, unscoped, with a dense token),
/// several runs in one `Or`, and runs under `And` / `Not`.
fn random_query(rng: &mut StdRng, round: usize) -> VixQuery {
    let count = rng.random_range(0..=40);
    match round % 8 {
        0 => in_list("svc", &random_svc_values(rng, count)),
        1 => in_list("id", &random_ids(rng, count)),
        2 => fulltext(
            &["log", "extra"],
            VixQuery::Or(random_tokens(rng, count.min(12), false)),
        ),
        3 => fulltext(
            &["log", "extra"],
            VixQuery::Or(random_tokens(rng, count.min(12), true)),
        ),
        4 => VixQuery::Or(random_tokens(rng, count.min(6), false)),
        5 => {
            // three adjacent runs and a non-point child in one Or
            let mut subs: Vec<VixQuery> = random_svc_values(rng, count / 2)
                .iter()
                .map(|value| exact("svc", value))
                .collect();
            subs.extend(
                random_ids(rng, count / 2)
                    .iter()
                    .map(|value| exact("id", value)),
            );
            subs.push(VixQuery::And(vec![token("gamma"), token("beta")]));
            subs.extend(random_tokens(rng, 3, false));
            VixQuery::Or(subs)
        }
        6 => VixQuery::And(vec![
            in_list("svc", &random_svc_values(rng, count)),
            fulltext(&["log"], token("alpha")),
        ]),
        _ => VixQuery::Not(Box::new(in_list("svc", &random_svc_values(rng, count)))),
    }
}

#[test]
fn merged_point_run_equals_the_per_leaf_union() {
    // the small bound: a few records and one terms chunk per wave, or (small
    // chunks) two or three chunks per wave — every run needs several waves
    for (seed, fixture, plist, small) in [
        (1u64, fixture(true), true, 8 * 1024),
        (2, fixture(false), false, 8 * 1024),
        (3, chunked_fixture(), false, 120 * 1024),
    ] {
        assert_eq!(fixture.plist.is_some(), plist);
        let memory = open_memory(fixture, None);
        let memory_per_leaf = open_memory(fixture, Some(0));
        let (merged, _) = open_ranged(fixture, None);
        let (per_leaf, _) = open_ranged(fixture, Some(0));
        let (waves, _) = open_ranged(fixture, Some(small));

        let check = |name: &str, query: &VixQuery| -> BooleanBuffer {
            let expected = per_leaf.eval(query).unwrap();
            assert_eq!(
                memory_per_leaf.eval(query).unwrap(),
                expected,
                "{name}: per-leaf, in memory"
            );
            assert_eq!(merged.eval(query).unwrap(), expected, "{name}: merged");
            assert_eq!(
                waves.eval(query).unwrap(),
                expected,
                "{name}: merged, small waves"
            );
            assert_eq!(
                memory.eval(query).unwrap(),
                expected,
                "{name}: merged, in memory"
            );
            assert_eq!(
                merged.count(query).unwrap(),
                expected.count_set_bits() as u64,
                "{name}: count"
            );
            expected
        };

        // ground truth from the written rows, not from any reader
        let truth = |values: &[&str]| -> BTreeSet<usize> {
            (0..ROWS)
                .filter(|row| values.contains(&fixture.svc[*row].as_str()))
                .collect()
        };
        let list = |values: &[&str]| -> VixQuery {
            VixQuery::Or(values.iter().map(|value| exact("svc", value)).collect())
        };

        let empty = check("empty Or", &VixQuery::Or(vec![]));
        assert_eq!(empty.count_set_bits(), 0);
        let absent = ["missing-001", "missing-002", "missing-003"];
        assert_eq!(
            check("only absent values", &list(&absent)).count_set_bits(),
            0
        );
        let single = ["frequent-007"];
        assert_eq!(
            rows_of(&check("single value", &list(&single))),
            truth(&single)
        );
        let one_present = ["missing-001", "rare-03", "missing-002"];
        let found = check("one present value among absent ones", &list(&one_present));
        assert_eq!(rows_of(&found), truth(&one_present));
        assert_eq!(found.count_set_bits(), 3);
        let duplicated = ["frequent-007", "frequent-007", "rare-03", "rare-03"];
        assert_eq!(
            rows_of(&check("duplicated values", &list(&duplicated))),
            truth(&duplicated)
        );
        let mixed = [
            "frequent-000",
            "rare-00",
            "missing-000",
            "frequent-119",
            "rare-39",
            "frequent-000",
        ];
        assert_eq!(
            rows_of(&check("out-of-row, inline and absent", &list(&mixed))),
            truth(&mixed)
        );
        // tokens share rows (a line holds several) and one of them is dense
        let overlapping = fulltext(
            &["log", "extra"],
            VixQuery::Or(vec![token("alpha"), token("beta"), token("gamma")]),
        );
        let hits = check("tokens sharing rows", &overlapping).count_set_bits();
        assert!(hits > ROWS / 2 && hits < ROWS, "{hits}");
        let dense = fulltext(
            &["log", "extra"],
            VixQuery::Or(vec![token("alpha"), token("every"), token("w007")]),
        );
        assert_eq!(check("a dense token", &dense).count_set_bits(), ROWS);

        let mut rng = StdRng::seed_from_u64(0x5eed + seed);
        for round in 0..64 {
            let query = random_query(&mut rng, round);
            check(&format!("round {round}: {query:?}"), &query);
        }
    }
}

/// Read calls of one evaluation as `(terms calls, plist calls)`.
fn calls(fixture: &Fixture, index: &LoggedSource) -> (usize, usize) {
    (
        index.calls_in(&fixture.terms).len(),
        fixture
            .plist
            .as_ref()
            .map_or(0, |plist| index.calls_in(plist).len()),
    )
}

#[test]
fn merged_point_run_reads_do_not_grow_with_the_number_of_values() {
    let fixture = fixture(true);
    let plist = fixture.plist.clone().unwrap();
    // every 7th frequent value and ids spread over the whole field
    let frequent: Vec<String> = (0..100)
        .map(|i| format!("frequent-{:03}", (i * 7) % FREQUENT))
        .collect();
    let ids: Vec<String> = (0..100)
        .map(|i| format!("id-{:05}", (i * 199 + 3) % IDS))
        .collect();
    for (field, values, out_of_row) in [("svc", &frequent, true), ("id", &ids, false)] {
        let mut merged_calls = Vec::new();
        for count in [1usize, 2, 10, 100] {
            let query = in_list(field, &values[..count]);
            let (per_leaf, per_leaf_index) = open_ranged(fixture, Some(0));
            let expected = per_leaf.eval(&query).unwrap();
            let (merged, merged_index) = open_ranged(fixture, None);
            assert_eq!(merged.eval(&query).unwrap(), expected, "{field} x{count}");

            let before = calls(fixture, &per_leaf_index);
            let after = calls(fixture, &merged_index);
            println!(
                "POINT_RUN_READS field={field} values={count} per_leaf(terms,plist)={before:?} \
                 merged(terms,plist)={after:?} per_leaf_bytes(terms,plist)=({},{}) \
                 merged_bytes(terms,plist)=({},{})",
                bytes_of(&per_leaf_index.calls_in(&fixture.terms)),
                bytes_of(&per_leaf_index.calls_in(&plist)),
                bytes_of(&merged_index.calls_in(&fixture.terms)),
                bytes_of(&merged_index.calls_in(&plist)),
            );
            // the per-leaf loop scans the terms table once per present value
            // and fetches each out-of-row record on its own
            assert_eq!(before.0, count, "{field} x{count}: per-leaf terms scans");
            assert_eq!(
                before.1,
                if out_of_row { count } else { 0 },
                "{field} x{count}: per-leaf plist reads"
            );
            // merged: every record in ONE plist round trip, and exactly the
            // records the per-leaf loop reads
            assert_eq!(
                after.1,
                usize::from(out_of_row),
                "{field} x{count}: merged plist waves"
            );
            assert_eq!(
                distinct_ranges(&merged_index.calls_in(&plist)),
                distinct_ranges(&per_leaf_index.calls_in(&plist)),
                "{field} x{count}: merged reads the per-leaf records"
            );
            assert!(
                bytes_of(&merged_index.calls_in(&fixture.terms))
                    <= bytes_of(&per_leaf_index.calls_in(&fixture.terms)),
                "{field} x{count}: merged terms bytes"
            );
            merged_calls.push(after);
        }
        // one value is not a run to merge: identical to the per-leaf read
        assert_eq!(merged_calls[0], (1, usize::from(out_of_row)), "{field}");
        // planning the run from the terms layout costs no read of its own:
        // on a reader that has not opened the terms table yet, a merged run
        // of ten values reads what one per-leaf scan reads
        let (cold_one, cold_one_index) = open_cold(fixture, Some(0));
        cold_one.eval(&in_list(field, &values[..1])).unwrap();
        let (cold_ten, cold_ten_index) = open_cold(fixture, None);
        cold_ten.eval(&in_list(field, &values[..10])).unwrap();
        let chunks_of_ten = merged_calls[2].0;
        assert_eq!(
            cold_ten_index.calls_in(&fixture.terms).len(),
            cold_one_index.calls_in(&fixture.terms).len() + chunks_of_ten - 1,
            "{field}: cold reader"
        );
        // the terms scan reads each touched chunk once: bounded by the
        // field's chunks, not by the values (100 values, at most 8 reads)
        let (terms_100, _) = merged_calls[3];
        assert!(terms_100 <= 8, "{field}: {merged_calls:?}");
    }
}

/// Admits optional growth for the first `admit` requests only and records
/// the absolute reader ownership each request asked for.
struct Admission {
    admit: AtomicUsize,
    tried: Mutex<Vec<usize>>,
}

impl Admission {
    fn new(admit: usize) -> Arc<Self> {
        Arc::new(Self {
            admit: AtomicUsize::new(admit),
            tried: Mutex::new(Vec::new()),
        })
    }
}

impl crate::VixReadOperation for Admission {
    fn is_cancelled(&self) -> bool {
        false
    }

    fn try_check_memory(&self, owned_bytes: usize) -> Result<bool> {
        self.tried.lock().push(owned_bytes);
        Ok(self
            .admit
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                left.checked_sub(1)
            })
            .is_ok())
    }
}

#[test]
fn merged_point_run_reserves_its_plist_waves_or_evaluates_per_leaf() {
    let fixture = fixture(true);
    let plist = fixture.plist.clone().unwrap();
    // neighbouring values: their records are adjacent in the plist blob
    // and their terms rows share one chunk
    let values: Vec<String> = (0..24).map(|i| format!("frequent-{i:03}")).collect();
    let query = in_list("svc", &values);
    let (per_leaf, per_leaf_index) = open_ranged(fixture, Some(0));
    let expected = per_leaf.eval(&query).unwrap();
    let per_leaf_terms = per_leaf_index.calls_in(&fixture.terms);
    let per_leaf_calls = per_leaf_index.calls_in(&plist);
    let records = distinct_ranges(&per_leaf_calls);
    assert_eq!(records.len(), values.len());
    assert_eq!(per_leaf_calls.len(), values.len(), "one read per value");
    assert_eq!(per_leaf_terms.len(), values.len(), "one scan per value");
    let record_bytes: u64 = records.iter().map(|(start, end)| end - start).sum();
    let largest = records
        .iter()
        .map(|(start, end)| end - start)
        .max()
        .unwrap();
    let wave_bytes = |wave: &Vec<Range<u64>>| bytes_of(std::slice::from_ref(wave));
    // Evaluate once first: the dictionary blocks the run resolves through
    // are then retained, so what the reader owns beyond `baseline` during
    // the measured evaluation is the run's own pending memory.
    let warm = |wave_max: Option<u64>| {
        let (reader, index) = open_ranged(fixture, wave_max);
        assert_eq!(reader.eval(&query).unwrap(), expected);
        index.calls.lock().clear();
        let baseline = reader.memory.total.load(Ordering::Acquire);
        assert_eq!(baseline, reader.memory.size());
        (reader, index, baseline)
    };

    // one terms scan and one plist wave: each reserved before its fetch,
    // released after the evaluation
    let (reader, index, baseline) = warm(None);
    let admitted = Admission::new(usize::MAX);
    let result =
        crate::source::with_read_operation(admitted.clone(), || reader.eval(&query)).unwrap();
    assert_eq!(result, expected);
    let tried = admitted.tried.lock().clone();
    assert_eq!(tried.len(), 2, "the terms scan, then the plist wave");
    let merged_terms = index.calls_in(&fixture.terms);
    assert_eq!(merged_terms.len(), 1);
    assert!(
        tried[0] >= baseline + 2 * bytes_of(&merged_terms) as usize,
        "the scan's chunk is charged before it is fetched: {tried:?}, baseline {baseline}, \
         fetched {}",
        bytes_of(&merged_terms)
    );
    assert!(
        tried[1] >= baseline + record_bytes as usize,
        "the wave's records are charged before they are fetched: {tried:?}, baseline \
         {baseline}, records {record_bytes}"
    );
    assert_eq!(index.calls_in(&plist).len(), 1);
    assert_eq!(distinct_ranges(&index.calls_in(&plist)), records);
    assert_eq!(
        reader.memory.total.load(Ordering::Acquire),
        baseline,
        "nothing stays pending"
    );
    // everything else the evaluation holds while its records are reserved
    // (the operation's scan workspace, the resolved ordinals)
    let other = tried[1] - record_bytes as usize;

    // declined: no error and nothing merged — the reads are the per-leaf
    // evaluation's, call for call, and so is the bitmap
    let (reader, index, baseline) = warm(None);
    let declined = Admission::new(0);
    let result =
        crate::source::with_read_operation(declined.clone(), || reader.eval(&query)).unwrap();
    assert_eq!(result, expected);
    assert_eq!(declined.tried.lock().len(), 1, "asked once");
    assert_eq!(index.calls_in(&fixture.terms), per_leaf_terms);
    assert_eq!(index.calls_in(&plist), per_leaf_calls);
    assert_eq!(reader.memory.total.load(Ordering::Acquire), baseline);

    // declined at the plist wave: the merged terms scan is abandoned and
    // the per-leaf evaluation decides
    let (reader, index, baseline) = warm(None);
    let late = Admission::new(1);
    let result = crate::source::with_read_operation(late.clone(), || reader.eval(&query)).unwrap();
    assert_eq!(result, expected);
    assert_eq!(late.tried.lock().len(), 2);
    assert_eq!(
        index.calls_in(&fixture.terms).len(),
        merged_terms.len() + per_leaf_terms.len()
    );
    assert_eq!(index.calls_in(&plist), per_leaf_calls);
    assert_eq!(reader.memory.total.load(Ordering::Acquire), baseline);

    // a bound of a few records: several waves, each within the bound and
    // each reserved; the run never holds all of its records at once
    let bound = 4 * largest;
    let (reader, index, baseline) = warm(Some(bound));
    let admitted = Admission::new(usize::MAX);
    let result =
        crate::source::with_read_operation(admitted.clone(), || reader.eval(&query)).unwrap();
    assert_eq!(result, expected);
    let waves = index.calls_in(&plist);
    assert!(
        waves.len() > 1 && waves.len() < values.len(),
        "{} waves",
        waves.len()
    );
    assert_eq!(distinct_ranges(&waves), records);
    for wave in &waves {
        assert!(wave.len() > 1, "a wave holds several records: {wave:?}");
        assert!(wave_bytes(wave) <= bound, "{wave:?} exceeds {bound}");
    }
    let tried = admitted.tried.lock().clone();
    assert_eq!(
        tried.len(),
        1 + waves.len(),
        "the terms scan and every wave are reserved"
    );
    // the window list of an earlier wave is reused by the later ones: at
    // most the list of the whole run comes on top of a wave's records
    let window_list = 2 * values.len() * std::mem::size_of::<Range<u64>>();
    assert!(window_list < (record_bytes - bound) as usize);
    for (wave, owned) in waves.iter().zip(&tried[1..]) {
        let bytes = wave_bytes(wave) as usize;
        assert!(*owned >= baseline + bytes);
        assert!(
            *owned <= other + bytes + window_list,
            "a wave charges its own records, never the whole run: owned {owned}, other \
             {other}, wave {bytes}, run {record_bytes}"
        );
    }
    assert_eq!(reader.memory.total.load(Ordering::Acquire), baseline);

    // a record above the bound is a wave of its own, reserved like any other
    let (reader, index, _) = warm(Some(1));
    let single = Admission::new(usize::MAX);
    let result =
        crate::source::with_read_operation(single.clone(), || reader.eval(&query)).unwrap();
    assert_eq!(result, expected);
    let calls = index.calls_in(&plist);
    assert_eq!(calls.len(), values.len());
    assert!(calls.iter().all(|call| call.len() == 1), "{calls:?}");
    assert_eq!(single.tried.lock().len(), 1 + values.len());

    // a hard refusal of the reader memory is not swallowed
    struct Refused;
    impl crate::VixReadOperation for Refused {
        fn is_cancelled(&self) -> bool {
            false
        }
        fn try_check_memory(&self, _owned_bytes: usize) -> Result<bool> {
            Err(VixError::Callback(anyhow::anyhow!("refused")))
        }
    }
    let (reader, _) = open_ranged(fixture, None);
    let result = crate::source::with_read_operation(Arc::new(Refused), || reader.eval(&query));
    assert!(
        result
            .unwrap_err()
            .chain()
            .any(|cause| cause.to_string() == "refused")
    );
}

/// The terms rows of a run are read in scans of bounded, reserved size: an
/// IN list of ids spread over many chunks of an all-inline file.
#[test]
fn merged_point_run_bounds_and_reserves_its_terms_scans() {
    let fixture = chunked_fixture();
    let values: Vec<String> = (0..100)
        .map(|i| format!("id-{:05}", (i * 599 + 3) % IDS))
        .collect();
    let query = in_list("id", &values);
    let (per_leaf, per_leaf_index) = open_ranged(fixture, Some(0));
    let expected = per_leaf.eval(&query).unwrap();
    assert_eq!(expected.count_set_bits(), 2 * values.len());
    // per leaf: one scan per value, each reading the one chunk of its id
    let per_leaf_calls = per_leaf_index.calls_in(&fixture.terms);
    assert_eq!(per_leaf_calls.len(), values.len());
    let chunks = distinct_ranges(&per_leaf_calls);
    assert!(
        chunks.len() > 8 && chunks.len() < values.len() / 2,
        "{chunks:?}"
    );
    let chunk_bytes: u64 = chunks.iter().map(|(start, end)| end - start).sum();
    let largest = chunks.iter().map(|(start, end)| end - start).max().unwrap();
    // a scan coalesces neighbouring chunks and may bridge a small gap
    let covered = |calls: &[Vec<Range<u64>>]| {
        chunks.iter().all(|(start, end)| {
            calls
                .iter()
                .flatten()
                .any(|read| read.start <= *start && *end <= read.end)
        })
    };
    let gaps = 16 * 1024 * chunks.len() as u64;
    let warm = |wave_max: Option<u64>| {
        let (reader, index) = open_ranged(fixture, wave_max);
        assert_eq!(reader.eval(&query).unwrap(), expected);
        index.calls.lock().clear();
        let baseline = reader.memory.total.load(Ordering::Acquire);
        assert_eq!(baseline, reader.memory.size());
        (reader, index, baseline)
    };

    // one scan for the run: every chunk once, reserved before it is fetched
    let (reader, index, baseline) = warm(None);
    let admitted = Admission::new(usize::MAX);
    let result =
        crate::source::with_read_operation(admitted.clone(), || reader.eval(&query)).unwrap();
    assert_eq!(result, expected);
    let calls = index.calls_in(&fixture.terms);
    assert!(calls.len() <= chunks.len(), "{} reads", calls.len());
    assert!(covered(&calls));
    assert!(bytes_of(&calls) <= chunk_bytes + gaps);
    assert!(bytes_of(&calls) * 4 < bytes_of(&per_leaf_calls));
    let tried = admitted.tried.lock().clone();
    assert_eq!(tried.len(), 1, "one reservation for the one scan");
    assert!(
        tried[0] >= baseline + 2 * bytes_of(&calls) as usize,
        "the scan's chunks are charged before they are fetched: {tried:?}, baseline \
         {baseline}, fetched {}",
        bytes_of(&calls)
    );
    assert_eq!(reader.memory.total.load(Ordering::Acquire), baseline);
    // what the evaluation holds besides the reserved chunks, at most
    let other = tried[0] - 2 * (chunk_bytes as usize - 16 * chunks.len());

    // declined: no error and nothing merged — the per-leaf evaluation's
    // scans, call for call
    let (reader, index, baseline) = warm(None);
    let declined = Admission::new(0);
    let result =
        crate::source::with_read_operation(declined.clone(), || reader.eval(&query)).unwrap();
    assert_eq!(result, expected);
    assert_eq!(declined.tried.lock().len(), 1, "asked once");
    assert_eq!(index.calls_in(&fixture.terms), per_leaf_calls);
    assert_eq!(reader.memory.total.load(Ordering::Acquire), baseline);

    // a bound of a few chunks: several scans, each reserving its own chunks
    let bound = 3 * largest;
    let (reader, index, baseline) = warm(Some(bound));
    let admitted = Admission::new(usize::MAX);
    let result =
        crate::source::with_read_operation(admitted.clone(), || reader.eval(&query)).unwrap();
    assert_eq!(result, expected);
    let calls = index.calls_in(&fixture.terms);
    assert!(covered(&calls));
    assert!(bytes_of(&calls) <= chunk_bytes + gaps);
    let tried = admitted.tried.lock().clone();
    assert!(
        tried.len() >= chunks.len() / 3 && tried.len() < chunks.len(),
        "{} scans for {} chunks",
        tried.len(),
        chunks.len()
    );
    for owned in &tried {
        assert!(*owned > baseline);
        assert!(
            *owned <= other + 2 * bound as usize + 16 * 1024,
            "a scan charges its own chunks, never the whole run: owned {owned}, other \
             {other}, bound {bound}, run {chunk_bytes}"
        );
    }
    assert!(2 * (chunk_bytes - bound) as usize > 64 * 1024);
    assert_eq!(reader.memory.total.load(Ordering::Acquire), baseline);

    // a chunk above the bound is a scan of its own, reserved like any other
    let (reader, index, _) = warm(Some(1));
    let single = Admission::new(usize::MAX);
    let result =
        crate::source::with_read_operation(single.clone(), || reader.eval(&query)).unwrap();
    assert_eq!(result, expected);
    let calls = index.calls_in(&fixture.terms);
    assert_eq!(calls.len(), chunks.len());
    assert_eq!(distinct_ranges(&calls), chunks);
    assert_eq!(single.tried.lock().len(), chunks.len());

    // a run of more values than the layout walk takes spans: the rows are
    // those the ids were written to, read in far fewer scans than values
    let many: Vec<usize> = (0..700).map(|i| (i * 83 + 1) % IDS).collect();
    let values: Vec<String> = many.iter().map(|id| format!("id-{id:05}")).collect();
    let (reader, index) = open_ranged(fixture, None);
    let found = reader.eval(&in_list("id", &values)).unwrap();
    let written: BTreeSet<usize> = many.iter().flat_map(|id| [2 * id, 2 * id + 1]).collect();
    assert_eq!(written.len(), 2 * many.len());
    assert_eq!(rows_of(&found), written);
    let reads = index.calls_in(&fixture.terms).len();
    assert!(reads <= 40, "{reads} terms reads for {} values", many.len());
}

/// A leaf with a dense-elided term reads none of its other records (as the
/// per-leaf evaluation), and the other leaves are still read in one wave.
#[test]
fn merged_point_run_with_a_dense_leaf_reads_the_per_leaf_records() {
    let fixture = fixture(true);
    let plist = fixture.plist.clone().unwrap();
    // `every` is dense in `log`; `alpha` and `beta` have out-of-row records
    let query = fulltext(
        &["log", "extra"],
        VixQuery::Or(vec![token("alpha"), token("every"), token("beta")]),
    );
    let (per_leaf, per_leaf_index) = open_ranged(fixture, Some(0));
    let expected = per_leaf.eval(&query).unwrap();
    assert_eq!(expected.count_set_bits(), ROWS);
    let (merged, merged_index) = open_ranged(fixture, None);
    assert_eq!(merged.eval(&query).unwrap(), expected);
    let records = distinct_ranges(&per_leaf_index.calls_in(&plist));
    // alpha@log, alpha@extra, beta@log
    assert_eq!(records.len(), 3, "{records:?}");
    assert_eq!(distinct_ranges(&merged_index.calls_in(&plist)), records);
    assert_eq!(merged_index.calls_in(&plist).len(), 1);
    // three leaves: one scan of the chunks of `extra` and `log` instead of
    // a scan per leaf
    let (per_leaf_terms, _) = calls(fixture, &per_leaf_index);
    let (merged_terms, _) = calls(fixture, &merged_index);
    assert!(
        merged_terms < per_leaf_terms,
        "merged {merged_terms} terms reads, per leaf {per_leaf_terms}"
    );
}

/// Rewrite the terms table of an in-memory reader: `(ordinal, doc_count,
/// cell)` for the listed terms, valid empty cells for every other term.
fn replace_terms(reader: &mut VixReader, cells: &[(u64, u64, Vec<u8>)]) {
    use arrow::array::{BinaryArray, UInt64Array};

    let mut counts = vec![0u64; reader.term_count as usize];
    let mut blobs = vec![Vec::new(); reader.term_count as usize];
    for (ordinal, doc_count, cell) in cells {
        counts[*ordinal as usize] = *doc_count;
        blobs[*ordinal as usize] = cell.clone();
    }
    let schema = Schema::new(vec![
        Field::new("doc_count", DataType::UInt64, false),
        Field::new("postings", DataType::Binary, false),
    ]);
    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(UInt64Array::from(counts)),
            Arc::new(BinaryArray::from_iter_values(
                blobs.iter().map(Vec::as_slice),
            )),
        ],
    )
    .unwrap();
    reader.terms_blob = Some(BlobHandle::Mem(Bytes::from(
        crate::container::write_vortex_blob(
            &schema,
            &[batch],
            crate::container::addressable_strategy(),
            1,
        )
        .unwrap(),
    )));
}

fn ordinal(reader: &VixReader, field: &str, token: &[u8]) -> u64 {
    let fid = reader
        .fields
        .iter()
        .position(|entry| entry.name == field)
        .unwrap() as u16;
    reader
        .lookup_exact(&reader.composite(token, fid))
        .unwrap()
        .unwrap()
}

/// Corrupt postings must end exactly as the per-leaf evaluation ends them:
/// an error when a leaf that is decoded holds them (a dense leaf elsewhere
/// in the run must not hide it), the all-ones bitmap when they sit in a
/// leaf that also holds a dense-elided term, which is never decoded.
#[test]
fn merged_point_run_treats_corrupt_postings_as_the_per_leaf_union() {
    let fixture = fixture(false);
    let rows = ROWS as u64;
    let out_of_range = postings::encode(&[ROWS as u32]).unwrap();
    let valid = postings::encode(&[3, 5]).unwrap();
    let query = fulltext(
        &["log", "extra"],
        VixQuery::Or(vec![token("alpha"), token("beta")]),
    );

    for (name, alpha_log, alpha_extra, beta_log, error) in [
        (
            "corrupt cell in a decoded leaf, dense leaf next to it",
            (rows, Vec::new()),
            (0, Vec::new()),
            (1, out_of_range.clone()),
            true,
        ),
        (
            "corrupt cell inside the dense leaf",
            (rows, Vec::new()),
            (1, out_of_range.clone()),
            (2, valid.clone()),
            false,
        ),
        (
            "corrupt cell, no dense term",
            (2, valid.clone()),
            (1, out_of_range.clone()),
            (2, valid.clone()),
            true,
        ),
        (
            "empty cell that is not dense-elided",
            (2, valid.clone()),
            (0, Vec::new()),
            (7, Vec::new()),
            true,
        ),
    ] {
        let mut merged = open_memory(fixture, None);
        let mut per_leaf = open_memory(fixture, Some(0));
        for reader in [&mut merged, &mut per_leaf] {
            let cells = [
                (
                    ordinal(reader, "log", b"alpha"),
                    alpha_log.0,
                    alpha_log.1.clone(),
                ),
                (
                    ordinal(reader, "extra", b"alpha"),
                    alpha_extra.0,
                    alpha_extra.1.clone(),
                ),
                (
                    ordinal(reader, "log", b"beta"),
                    beta_log.0,
                    beta_log.1.clone(),
                ),
            ];
            replace_terms(reader, &cells);
        }
        let expected = per_leaf.eval_query(&query, None);
        let got = merged.eval_query(&query, None);
        if error {
            let expected = expected.unwrap_err();
            assert!(matches!(expected, VixError::Malformed(_)), "{name}");
            assert_eq!(got.unwrap_err().to_string(), expected.to_string(), "{name}");
        } else {
            let expected = expected.unwrap();
            assert_eq!(expected.count_set_bits(), ROWS, "{name}");
            assert_eq!(got.unwrap(), expected, "{name}");
        }
    }
}
