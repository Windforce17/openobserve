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

use std::{
    ops::Range,
    sync::{
        Condvar,
        atomic::{AtomicUsize, Ordering},
    },
};

use arrow::{
    array::{ArrayRef, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema},
};
use futures::{FutureExt, future::BoxFuture};
use vortex_index::{VixWriter, VixWriterOptions};

use super::*;

const MIB: usize = 1024 * 1024;
/// The fetch byte gate of a 24 GiB querier.
const GATE: usize = 256 * MIB;
/// Distinct `trace_id` values of a fixture: enough that its filter section
/// is larger than the eager tail an open reads and keeps, so that the
/// section is not in memory after an open. Its end is: the section crosses
/// into that tail, and a read of the section, or of a block, fetches only
/// what the tail does not hold.
const ROWS: usize = 25_000;
/// Reads at least this long are whole-section reads; a block read is 32
/// bytes.
const SECTION_READ: usize = 4096;

/// Whether `cost` is ONE read of a section of `section` bytes.
fn is_load(cost: (usize, usize), section: usize) -> bool {
    cost.0 == 1 && (SECTION_READ..=section).contains(&cost.1)
}

/// Whether `cost` is that of `blocks` addressed blocks, each read alone.
fn is_blocks(cost: (usize, usize), blocks: usize) -> bool {
    (1..=blocks).contains(&cost.0) && cost.1 == cost.0 * 32
}

/// A sidecar's bytes behind a source that keeps nothing in memory for a
/// probe (`resident` stays `None`) and counts the reads that reach it. A
/// batch of ranges arrives here one range at a time.
struct CountingSource {
    data: Bytes,
    reads: AtomicUsize,
    bytes: AtomicUsize,
    /// Reads of at least this many bytes fail.
    fail_from: AtomicUsize,
    /// Reads of at least this many bytes wait until [`Self::release`].
    hold_from: AtomicUsize,
    /// Reads that got as far as that wait.
    waiting: AtomicUsize,
    released: std::sync::Mutex<bool>,
    wake: Condvar,
}

impl CountingSource {
    fn new(data: Bytes) -> Arc<Self> {
        Arc::new(Self {
            data,
            reads: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            fail_from: AtomicUsize::new(usize::MAX),
            hold_from: AtomicUsize::new(usize::MAX),
            waiting: AtomicUsize::new(0),
            released: std::sync::Mutex::new(false),
            wake: Condvar::new(),
        })
    }

    /// (reads, bytes) that reached the source so far.
    fn reads(&self) -> (usize, usize) {
        (
            self.reads.load(Ordering::SeqCst),
            self.bytes.load(Ordering::SeqCst),
        )
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.wake.notify_all();
    }
}

impl VixRangeSource for CountingSource {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }

    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        let len = (range.end - range.start) as usize;
        if len >= self.fail_from.load(Ordering::SeqCst) {
            let error = anyhow::anyhow!("injected failure of a {len}-byte read");
            return futures::future::ready(Err(error)).boxed();
        }
        if len >= self.hold_from.load(Ordering::SeqCst) {
            let mut released = self.released.lock().unwrap();
            self.waiting.fetch_add(1, Ordering::SeqCst);
            while !*released {
                released = self.wake.wait(released).unwrap();
            }
        }
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.bytes.fetch_add(len, Ordering::SeqCst);
        let bytes = self.data.slice(range.start as usize..range.end as usize);
        futures::future::ready(Ok(bytes)).boxed()
    }
}

/// A sidecar of `ROWS` rows with the ids `t-{salt}-{row:06}` in `trace_id`.
fn sidecar(salt: &str, opts: VixWriterOptions) -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("trace_id", DataType::Utf8, true),
    ]));
    let ids: Vec<String> = (0..ROWS).map(|i| format!("t-{salt}-{i:06}")).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(
                (0..ROWS as i64).map(|i| 1_000 + i).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                ids.iter().map(String::as_str).collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )
    .unwrap();
    let source =
        StringArray::from_iter_values(ids.iter().map(|t| format!(r#"{{"trace_id":"{t}"}}"#)));
    let mut writer = VixWriter::new(&schema, opts, false);
    writer
        .push_batch_with_source(&batch, &source, None)
        .unwrap();
    let (_, index) = writer.finish().unwrap();
    Bytes::from(index.expect("an indexed build emits a sidecar"))
}

/// Typical trace-stream layout: `trace_id` is bloom-only and
/// answered by the composite section; the column set is licensed.
static COMPOSITE: LazyLock<Bytes> = LazyLock::new(|| {
    sidecar(
        "c",
        VixWriterOptions {
            bloom_field_names: Vec::new(),
            bloom_only_field_names: vec!["trace_id".to_string()],
            bloom_composite: true,
            bloom_fpp: 1e-9,
            columns_complete: true,
            ..Default::default()
        },
    )
});

/// `trace_id` term-indexed with a section of its own and no composite.
static PER_FIELD: LazyLock<Bytes> = LazyLock::new(|| {
    sidecar(
        "f",
        VixWriterOptions {
            bloom_field_names: vec!["trace_id".to_string()],
            bloom_only_field_names: Vec::new(),
            bloom_composite: false,
            bloom_fpp: 1e-9,
            ..Default::default()
        },
    )
});

/// No bloom blob at all (the pre-capability shape).
static BLOOMLESS: LazyLock<Bytes> = LazyLock::new(|| {
    sidecar(
        "n",
        VixWriterOptions {
            bloom_field_names: Vec::new(),
            bloom_only_field_names: Vec::new(),
            bloom_composite: false,
            ..Default::default()
        },
    )
});

/// One sidecar identity and the source its reads go to.
struct Sidecar {
    key: ReaderCacheKey,
    source: Arc<CountingSource>,
}

impl Sidecar {
    fn new(name: &str, data: &Bytes) -> Self {
        Self {
            key: ReaderCacheKey::new(format!("files/o/traces/s/{name}.vix"), 0, data.len() as i64),
            source: CountingSource::new(data.clone()),
        }
    }

    fn probe(
        &self,
        cache: &Mutex<ProbeCache>,
        predicates: &[ProbePredicate],
    ) -> anyhow::Result<Probed> {
        let source = Arc::clone(&self.source);
        probe_sidecar(cache, &self.key, predicates, move || {
            source as Arc<dyn VixRangeSource>
        })
    }

    /// The verdict of `predicates` and the (reads, bytes) it cost.
    fn verdict(
        &self,
        cache: &Mutex<ProbeCache>,
        predicates: &[ProbePredicate],
    ) -> (Verdict, (usize, usize)) {
        let before = self.source.reads();
        let probed = self.probe(cache, predicates).expect("the probe succeeds");
        assert_eq!(probed.load_error, None);
        let after = self.source.reads();
        (probed.verdict, (after.0 - before.0, after.1 - before.1))
    }
}

/// A cache that may hold `max_bytes` of section bodies (0: none).
fn cache(max_bytes: usize) -> Mutex<ProbeCache> {
    Mutex::new(ProbeCache::new(HeldSections::new(max_bytes, GATE)))
}

/// (bytes, sections) the cache accounts as held, checked against the bodies
/// that are really in it.
fn held(cache: &Mutex<ProbeCache>) -> (usize, usize) {
    let cache = cache.lock();
    let bodies: Vec<usize> = cache
        .held
        .lru
        .iter()
        .flat_map(|(_, held)| held.bodies.iter().map(|(_, body)| body.len()))
        .collect();
    assert_eq!(cache.held.bytes, bodies.iter().sum::<usize>());
    assert_eq!(cache.held.sections, bodies.len());
    assert!(cache.held.bytes <= cache.held.max_bytes);
    (cache.held.bytes, cache.held.sections)
}

fn predicate(field: &str, values: &[&str], composite_fallback: bool) -> ProbePredicate {
    ProbePredicate {
        field: field.to_string(),
        values: values.iter().map(|value| value.to_string()).collect(),
        composite_fallback,
    }
}

fn trace_id(values: &[&str]) -> Vec<ProbePredicate> {
    vec![predicate("trace_id", values, true)]
}

/// Bytes of the section that answers `trace_id` in the sidecar `data`.
fn section_bytes(data: &Bytes, field: &str) -> usize {
    let view = FileBloomProbe::open_sidecar(CountingSource::new(data.clone())).unwrap();
    let section = view
        .sections()
        .iter()
        .find(|section| section.field == field)
        .unwrap_or_else(|| panic!("no section {field:?}"));
    let bytes = section.num_blocks as usize * 32;
    assert!(
        bytes as u64 > vortex_index::DEFAULT_TAIL_FETCH_BYTES,
        "the fixture's section ({bytes} bytes) must not fit the eager tail"
    );
    bytes
}

fn composite_bytes() -> usize {
    section_bytes(&COMPOSITE, vortex_index::bloom::COMPOSITE_BLOOM_FIELD)
}

#[test]
fn the_first_probe_loads_the_section_and_later_probes_read_nothing() {
    let section = composite_bytes();
    let holding = cache(64 * MIB);
    let a = Sidecar::new("a", &COMPOSITE);
    // the same sidecar with nothing held: the reads and verdicts of today
    let per_block = cache(0);
    let b = Sidecar::new("a", &COMPOSITE);

    // the open, then ONE read of exactly the section
    let opened = {
        let source = CountingSource::new(COMPOSITE.clone());
        FileBloomProbe::open_sidecar(Arc::clone(&source) as Arc<dyn VixRangeSource>).unwrap();
        source.reads()
    };
    let (verdict, cost) = a.verdict(&holding, &trace_id(&["t-nowhere"]));
    assert_eq!(verdict, Verdict::Drop);
    let cost = (cost.0 - opened.0, cost.1 - opened.1);
    assert!(is_load(cost, section), "{cost:?}");
    assert_eq!(held(&holding), (section, 1));
    let (verdict, cost) = b.verdict(&per_block, &trace_id(&["t-nowhere"]));
    assert_eq!(verdict, Verdict::Drop);
    // three guard blocks and the value's block
    let cost = (cost.0 - opened.0, cost.1 - opened.1);
    assert!(is_blocks(cost, 4), "{cost:?}");

    for i in 0..400usize {
        let present = format!("t-c-{:06}", (i * 61) % ROWS);
        let absent = format!("t-c-{:06}", ROWS + i);
        for (values, expected) in [
            (vec![present.as_str()], Some(Verdict::Hit)),
            (vec![absent.as_str()], None),
            (vec![absent.as_str(), present.as_str()], Some(Verdict::Hit)),
        ] {
            let predicates = trace_id(&values);
            let (from_memory, cost) = a.verdict(&holding, &predicates);
            assert_eq!(cost, (0, 0), "probe {i} of a held section read something");
            let (from_blocks, cost) = b.verdict(&per_block, &predicates);
            assert!(is_blocks(cost, 3 + values.len()), "probe {i}: {cost:?}");
            assert_eq!(from_memory, from_blocks, "probe {i} of {values:?}");
            if let Some(expected) = expected {
                assert_eq!(from_memory, expected, "probe {i} of {values:?}");
            }
        }
    }
    assert_eq!(held(&holding), (section, 1));
    assert_eq!(held(&per_block), (0, 0));
}

#[test]
fn nothing_held_reads_what_the_view_reads_per_block() {
    let per_block = cache(0);
    let a = Sidecar::new("a", &PER_FIELD);
    // the view on its own, as every probe used it before sections were held
    let source = CountingSource::new(PER_FIELD.clone());
    let view =
        FileBloomProbe::open_sidecar(Arc::clone(&source) as Arc<dyn VixRangeSource>).unwrap();

    for i in 0..200usize {
        let present = format!("t-f-{:06}", (i * 97) % ROWS);
        let absent = format!("t-f-{:06}", ROWS + i);
        let values = [present.as_str(), absent.as_str(), "t-nowhere"];
        let values = &values[i % 3..];
        let (verdict, _) = a.verdict(&per_block, &trace_id(values));
        let raw: Vec<&[u8]> = values.iter().map(|value| value.as_bytes()).collect();
        let hits = view.probe("trace_id", &raw, true).unwrap().unwrap();
        let expected = if hits.iter().any(|hit| *hit) {
            Verdict::Hit
        } else {
            Verdict::Drop
        };
        assert_eq!(verdict, expected, "probe {i}");
        // the same reads reached both sources, the open included
        assert_eq!(a.source.reads(), source.reads(), "probe {i}");
    }
    assert_eq!(held(&per_block), (0, 0));
}

#[test]
fn a_section_over_the_per_section_limit_is_read_per_block() {
    let section = composite_bytes();
    let over_the_share_of_the_bound =
        Mutex::new(ProbeCache::new(HeldSections::new(8 * section - 8, GATE)));
    let over_the_share_of_the_gate = Mutex::new(ProbeCache::new(HeldSections::new(
        64 * MIB,
        8 * section - 8,
    )));
    let within_both = Mutex::new(ProbeCache::new(HeldSections::new(8 * section, 8 * section)));
    for (limited, loads) in [
        (&over_the_share_of_the_bound, false),
        (&over_the_share_of_the_gate, false),
        (&within_both, true),
    ] {
        let a = Sidecar::new("a", &COMPOSITE);
        a.verdict(limited, &trace_id(&["t-nowhere"]));
        let per_block = cache(0);
        let b = Sidecar::new("a", &COMPOSITE);
        b.verdict(&per_block, &[]); // open only
        for (value, expected) in [("t-c-000007", Verdict::Hit), ("t-nowhere", Verdict::Drop)] {
            let (verdict, cost) = a.verdict(limited, &trace_id(&[value]));
            assert_eq!(verdict, expected);
            let (_, blocks) = b.verdict(&per_block, &trace_id(&[value]));
            assert!(is_blocks(blocks, 4), "{blocks:?}");
            if loads {
                assert_eq!(cost, (0, 0));
                assert_eq!(held(limited), (section, 1));
            } else {
                assert_eq!(cost, blocks, "guards and the value, block by block");
                assert_eq!(held(limited), (0, 0));
            }
        }
    }
}

#[test]
fn the_bound_holds_and_a_released_sidecar_loads_again() {
    let section = composite_bytes();
    // room for eight sections of this size; no sidecar counts as probed
    // lately
    let holding = cache(8 * section);
    holding.lock().held.min_idle = Duration::ZERO;
    let sidecars: Vec<Sidecar> = (0..10)
        .map(|i| Sidecar::new(&format!("file-{i}"), &COMPOSITE))
        .collect();
    for (i, sidecar) in sidecars.iter().enumerate() {
        let (verdict, _) = sidecar.verdict(&holding, &trace_id(&["t-c-000001"]));
        assert_eq!(verdict, Verdict::Hit);
        assert_eq!(held(&holding), ((i + 1).min(8) * section, (i + 1).min(8)));
    }
    // the two least recently probed sidecars made room for the last two
    let (verdict, cost) = sidecars[9].verdict(&holding, &trace_id(&["t-nowhere"]));
    assert_eq!((verdict, cost), (Verdict::Drop, (0, 0)));
    let (verdict, cost) = sidecars[0].verdict(&holding, &trace_id(&["t-nowhere"]));
    assert_eq!(verdict, Verdict::Drop);
    assert!(
        is_load(cost, section),
        "a released sidecar loads its section again: {cost:?}"
    );
    assert_eq!(held(&holding), (8 * section, 8));
    // ... which released the next least recently probed one (2), not 3
    let (_, cost) = sidecars[3].verdict(&holding, &trace_id(&["t-nowhere"]));
    assert_eq!(cost, (0, 0));
    let (_, cost) = sidecars[2].verdict(&holding, &trace_id(&["t-nowhere"]));
    assert!(is_load(cost, section), "{cost:?}");
    assert_eq!(held(&holding), (8 * section, 8));
}

#[test]
fn sidecars_probed_lately_keep_their_sections_and_the_rest_is_read_per_block() {
    let section = composite_bytes();
    // room for eight sections of this size, ten sidecars probed in turn
    let holding = cache(8 * section);
    let per_block = cache(0);
    let sidecars: Vec<(Sidecar, Sidecar)> = (0..10)
        .map(|i| {
            let name = format!("file-{i}");
            (
                Sidecar::new(&name, &COMPOSITE),
                Sidecar::new(&name, &COMPOSITE),
            )
        })
        .collect();
    for round in 0..3 {
        for (i, (a, b)) in sidecars.iter().enumerate() {
            let value = format!("t-c-{:06}", (round * 7 + i) * 1_000);
            for values in [[value.as_str()], ["t-nowhere"]] {
                let predicates = trace_id(&values);
                let opens = round == 0 && values[0] != "t-nowhere";
                let (verdict, cost) = a.verdict(&holding, &predicates);
                let (expected, blocks) = b.verdict(&per_block, &predicates);
                assert_eq!(verdict, expected, "round {round} sidecar {i}");
                if i >= 8 {
                    // no room, and nobody is to make room: read as if
                    // nothing were held
                    assert_eq!(cost, blocks, "round {round} sidecar {i}");
                } else if !opens {
                    assert_eq!(cost, (0, 0), "round {round} sidecar {i}");
                }
            }
            let sidecars_held = if round == 0 { (i + 1).min(8) } else { 8 };
            assert_eq!(held(&holding), (sidecars_held * section, sidecars_held));
        }
    }

    // once the held sidecars have not been probed for long enough, the
    // least recently probed one makes room
    holding.lock().held.min_idle = Duration::ZERO;
    let (verdict, cost) = sidecars[8].0.verdict(&holding, &trace_id(&["t-nowhere"]));
    assert_eq!(verdict, Verdict::Drop);
    assert!(is_load(cost, section), "{cost:?}");
    assert_eq!(held(&holding), (8 * section, 8));
    let (_, cost) = sidecars[0].0.verdict(&holding, &trace_id(&["t-nowhere"]));
    assert!(
        is_load(cost, section),
        "sidecar 0 was the one released: {cost:?}"
    );
}

#[test]
fn a_replaced_or_evicted_view_takes_its_sections_with_it() {
    let section = composite_bytes();
    let holding = cache(64 * MIB);
    let a = Sidecar::new("a", &COMPOSITE);
    a.verdict(&holding, &trace_id(&["t-nowhere"]));
    assert_eq!(held(&holding), (section, 1));

    // replaced: a second open of the same identity
    let view = Arc::new(
        FileBloomProbe::open_sidecar(Arc::clone(&a.source) as Arc<dyn VixRangeSource>).unwrap(),
    );
    holding.lock().insert(a.key.clone(), Arc::clone(&view));
    assert_eq!(held(&holding), (0, 0));
    let (verdict, cost) = a.verdict(&holding, &trace_id(&["t-c-000002"]));
    assert_eq!(verdict, Verdict::Hit);
    assert!(is_load(cost, section), "{cost:?}");
    assert_eq!(held(&holding), (section, 1));

    // evicted: views of other sidecars fill the view cache (a view is
    // accounted with its file name, here 9 MiB each)
    for i in 0..9 {
        let name = format!("{i}{}", "x".repeat(9 * MIB));
        holding
            .lock()
            .insert(ReaderCacheKey::new(name, 0, 1), Arc::clone(&view));
    }
    assert!(
        holding.lock().lru.peek(&a.key).is_none(),
        "the view is gone"
    );
    assert_eq!(held(&holding), (0, 0), "and so are its sections");

    // a section read for a sidecar whose view left meanwhile is not held
    holding
        .lock()
        .hold(&a.key, 0, Bytes::from(vec![0u8; section]));
    assert_eq!(held(&holding), (0, 0));
}

#[test]
fn a_failed_section_load_is_answered_from_the_blocks_and_reported() {
    let section = composite_bytes();
    let holding = cache(64 * MIB);
    let a = Sidecar::new("a", &COMPOSITE);
    let per_block = cache(0);
    let b = Sidecar::new("a", &COMPOSITE);
    a.verdict(&holding, &[]); // open only
    b.verdict(&per_block, &[]);
    assert_eq!(held(&holding), (0, 0));

    // the whole-section read fails; block reads work
    a.source.fail_from.store(SECTION_READ, Ordering::SeqCst);
    for value in ["t-c-000003", "t-nowhere"] {
        let before = a.source.reads();
        let probed = a.probe(&holding, &trace_id(&[value])).unwrap();
        let (expected, blocks) = b.verdict(&per_block, &trace_id(&[value]));
        assert_eq!(probed.verdict, expected, "{value}");
        let error = probed.load_error.expect("the failed load is reported");
        assert!(error.contains("injected failure of a "), "{error}");
        let after = a.source.reads();
        assert!(is_blocks(blocks, 4), "{blocks:?}");
        assert_eq!((after.0 - before.0, after.1 - before.1), blocks);
        assert_eq!(held(&holding), (0, 0));
    }

    // the next probe after the failure loads
    a.source.fail_from.store(usize::MAX, Ordering::SeqCst);
    let (verdict, cost) = a.verdict(&holding, &trace_id(&["t-nowhere"]));
    assert_eq!(verdict, Verdict::Drop);
    assert!(is_load(cost, section), "{cost:?}");
    assert_eq!(held(&holding), (section, 1));

    // every read fails: the probe fails (the stage keeps the file), with
    // and without held sections
    for failing in [&holding, &per_block] {
        let c = Sidecar::new("c", &COMPOSITE);
        c.verdict(failing, &[]);
        c.source.fail_from.store(0, Ordering::SeqCst);
        let error = c
            .probe(failing, &trace_id(&["t-nowhere"]))
            .err()
            .expect("no verdict without a read");
        assert!(
            format!("{error:#}").contains("injected failure"),
            "{error:#}"
        );
    }
    assert_eq!(held(&holding), (section, 1));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_probe_abandoned_at_the_deadline_still_holds_its_section() {
    let section = composite_bytes();
    let holding = Arc::new(cache(64 * MIB));
    let a = Arc::new(Sidecar::new("a", &COMPOSITE));
    a.verdict(&holding, &[]); // open only
    a.source.hold_from.store(SECTION_READ, Ordering::SeqCst);

    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    let probe = {
        let (holding, a) = (Arc::clone(&holding), Arc::clone(&a));
        crate::vix::source::run_probe(Some(deadline), move || {
            a.probe(&holding, &trace_id(&["t-nowhere"]))
        })
    };
    assert!(
        matches!(probe.await, Err(ProbeError::Deadline)),
        "the stage stops waiting at its deadline"
    );
    assert_eq!(
        a.source.waiting.load(Ordering::SeqCst),
        1,
        "the section read had started"
    );
    assert_eq!(held(&holding), (0, 0));

    // the read returns after the deadline: the probe finishes in the
    // background and the next query finds the section in memory
    a.source.release();
    let waited = Instant::now();
    while held(&holding) != (section, 1) {
        assert!(waited.elapsed() < Duration::from_secs(30), "never held");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (verdict, cost) = a.verdict(&holding, &trace_id(&["t-nowhere"]));
    assert_eq!((verdict, cost), (Verdict::Drop, (0, 0)));
}

#[test]
fn first_probes_at_the_same_moment_hold_one_body() {
    let section = composite_bytes();
    let holding = cache(64 * MIB);
    let a = Sidecar::new("a", &COMPOSITE);
    a.verdict(&holding, &[]); // open only
    let opened = a.source.reads();
    // every section read waits until all eight are under way
    a.source.hold_from.store(SECTION_READ, Ordering::SeqCst);
    let start = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        let probes: Vec<_> = (0..8)
            .map(|i| {
                let (a, holding, start) = (&a, &holding, &start);
                scope.spawn(move || {
                    start.wait();
                    let value = if i % 2 == 0 {
                        "t-c-000004"
                    } else {
                        "t-nowhere"
                    };
                    (i, a.probe(holding, &trace_id(&[value])).unwrap().verdict)
                })
            })
            .collect();
        let waited = Instant::now();
        while a.source.waiting.load(Ordering::SeqCst) < 8 {
            assert!(
                waited.elapsed() < Duration::from_secs(30),
                "not all loading"
            );
            std::thread::yield_now();
        }
        a.source.release();
        for probe in probes {
            let (i, verdict) = probe.join().unwrap();
            let expected = if i % 2 == 0 {
                Verdict::Hit
            } else {
                Verdict::Drop
            };
            assert_eq!(verdict, expected, "probe {i}");
        }
    });
    // each probe found nothing held and read the section for itself; the
    // cache holds and accounts one body
    let (reads, bytes) = a.source.reads();
    assert_eq!(reads - opened.0, 8);
    assert_eq!((bytes - opened.1) % 8, 0);
    assert!(is_load((1, (bytes - opened.1) / 8), section));
    assert_eq!(held(&holding), (section, 1));
}

#[test]
fn verdicts_are_those_of_the_per_block_path_case_by_case() {
    let present = |salt: &str| format!("t-{salt}-000123");
    let (c, f) = (present("c"), present("f"));
    let cases: Vec<(&str, &Bytes, Vec<ProbePredicate>, Verdict)> = vec![
        // composite fallback with guard probes
        ("composite hit", &COMPOSITE, trace_id(&[&c]), Verdict::Hit),
        (
            "composite miss",
            &COMPOSITE,
            trace_id(&["t-nowhere"]),
            Verdict::Drop,
        ),
        (
            "composite, several values, one present",
            &COMPOSITE,
            trace_id(&["t-nowhere", &c, "t-neither"]),
            Verdict::Hit,
        ),
        (
            "composite, several values, none present",
            &COMPOSITE,
            trace_id(&["t-nowhere", "t-neither", "t-nor"]),
            Verdict::Drop,
        ),
        (
            "composite, no value",
            &COMPOSITE,
            trace_id(&[]),
            Verdict::Drop,
        ),
        (
            "composite not allowed for the field",
            &COMPOSITE,
            vec![predicate("trace_id", &[&c], false)],
            Verdict::NoInfo,
        ),
        (
            "a field absent from the licensed fields table",
            &COMPOSITE,
            vec![
                predicate("trace_id", &[&c], true),
                predicate("no_such_field", &["x"], true),
            ],
            Verdict::DropAbsent,
        ),
        (
            "AND: a miss after a hit",
            &COMPOSITE,
            vec![
                predicate("trace_id", &[&c], true),
                predicate("trace_id", &["t-nowhere"], true),
            ],
            Verdict::Drop,
        ),
        (
            "AND: no info cannot rescue a miss",
            &COMPOSITE,
            vec![
                predicate("trace_id", &[&c], false),
                predicate("trace_id", &["t-nowhere"], true),
            ],
            Verdict::Drop,
        ),
        (
            "AND: no info beside a hit",
            &COMPOSITE,
            vec![
                predicate("trace_id", &[&c], true),
                predicate("trace_id", &[&c], false),
            ],
            Verdict::NoInfo,
        ),
        // the field's own section
        ("own section hit", &PER_FIELD, trace_id(&[&f]), Verdict::Hit),
        (
            "own section miss",
            &PER_FIELD,
            trace_id(&["t-nowhere"]),
            Verdict::Drop,
        ),
        (
            "own section, several values",
            &PER_FIELD,
            trace_id(&["t-nowhere", "t-neither", &f]),
            Verdict::Hit,
        ),
        (
            "own section, no value",
            &PER_FIELD,
            trace_id(&[]),
            Verdict::Drop,
        ),
        (
            "a field without a filter, fields table not licensed",
            &PER_FIELD,
            vec![predicate("no_such_field", &["x"], true)],
            Verdict::NoInfo,
        ),
        // no bloom blob
        (
            "no bloom blob",
            &BLOOMLESS,
            trace_id(&["t-n-000123"]),
            Verdict::NoBlob,
        ),
    ];
    for (name, data, predicates, expected) in cases {
        let per_block = cache(0);
        let holding = cache(64 * MIB);
        let a = Sidecar::new("a", data);
        let b = Sidecar::new("a", data);
        let (today, _) = a.verdict(&per_block, &predicates);
        let (loading, _) = b.verdict(&holding, &predicates);
        let (from_memory, cost) = b.verdict(&holding, &predicates);
        assert_eq!(today, expected, "{name}: per block");
        assert_eq!(loading, expected, "{name}: the probe that loads");
        assert_eq!(from_memory, expected, "{name}: from the held section");
        assert_eq!(cost, (0, 0), "{name}: the second probe reads nothing");
        assert_eq!(held(&per_block), (0, 0), "{name}");
    }
}
