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

//! Measurement of the per-file bloom probe on local sidecars: the reads that
//! reach the object store and the wall time per probe, with nothing held
//! (every probe reads the blocks it addresses) and with section bodies held.
//! Prints counts, sizes and timings only, never a value of the files.
//!
//! ```text
//! FILE_BLOOM_SAMPLES=/a.vxi,/b.vxi cargo test -p search --release --lib \
//!   file_bloom_probe_reads -- --ignored --nocapture
//! ```
//!
//! Each `.vxi` needs its `.vix` beside it (present values come from its docs
//! column). `FILE_BLOOM_FIELDS` (default `trace_id,span_id`),
//! `FILE_BLOOM_TAIL` (eager tail bytes, default 786432),
//! `FILE_BLOOM_STAGE_FILES` (default 200) and `FILE_BLOOM_STAGE_CONCURRENCY`
//! (default 64) adjust it. With `FILE_BLOOM_TABLE_ONLY` set, only the open
//! and the section table of every sidecar are printed (no `.vix` needed).
//! The reads of probes that run together are limited by
//! `ZO_VIX_FETCH_CONCURRENCY`, as in the server.

use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};

use arrow::array::{Array, AsArray};
use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, local::LocalFileSystem,
};
use vortex_index::VixReader;

use super::*;
use crate::vix::source::StoreRangeSource;

const MIB: usize = 1024 * 1024;

/// The local file system, counting the range requests that reach it and
/// their bytes, and delaying each by a fixed time awaited on the runtime, so
/// that requests issued together overlap.
#[derive(Debug)]
struct CountingStore {
    inner: LocalFileSystem,
    gets: AtomicUsize,
    bytes: AtomicU64,
    delay_ms: AtomicU64,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl CountingStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: LocalFileSystem::new(),
            gets: AtomicUsize::new(0),
            bytes: AtomicU64::new(0),
            delay_ms: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        })
    }

    /// (requests, bytes) so far.
    fn snapshot(&self) -> (usize, u64) {
        (
            self.gets.load(Ordering::SeqCst),
            self.bytes.load(Ordering::SeqCst),
        )
    }

    fn delay(&self, ms: u64) {
        self.delay_ms.store(ms, Ordering::SeqCst);
    }
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn get_opts(
        &self,
        path: &object_store::path::Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let head = options.head;
        let result = self.inner.get_opts(path, options).await?;
        if head {
            return Ok(result);
        }
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.bytes
            .fetch_add(result.range.end - result.range.start, Ordering::SeqCst);
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        let delay = self.delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        let meta = result.meta.clone();
        let range = result.range.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        let stream = result.into_stream();
        Ok(GetResult {
            payload: object_store::GetResultPayload::Stream(stream),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    async fn put_opts(
        &self,
        path: &object_store::path::Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &object_store::path::Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// `path` behind the range planning and byte admission of the search read
/// path, on `store`.
fn source(
    store: &Arc<CountingStore>,
    path: &Path,
    handle: &tokio::runtime::Handle,
) -> Arc<dyn VixRangeSource> {
    let size = std::fs::metadata(path).expect("sample readable").len();
    let location = object_store::path::Path::from_filesystem_path(path).expect("sample path");
    Arc::new(StoreRangeSource::new(
        Arc::clone(store) as Arc<dyn ObjectStore>,
        location,
        size,
        handle.clone(),
    ))
}

/// One sample sidecar; `key(copy)` are distinct cache identities of it.
struct Sample {
    name: String,
    path: PathBuf,
    size: u64,
    /// Bytes of the section that answers the bloom-only fields.
    section: usize,
}

impl Sample {
    fn key(&self, copy: usize) -> ReaderCacheKey {
        ReaderCacheKey::new(
            format!("bench/{}#{copy}.vix", self.name),
            0,
            self.size as i64,
        )
    }
}

struct Bench {
    handle: tokio::runtime::Handle,
    fetch_gate: usize,
}

impl Bench {
    fn cache(&self, max_bytes: usize) -> Mutex<ProbeCache> {
        Mutex::new(ProbeCache::new(HeldSections::new(
            max_bytes,
            self.fetch_gate,
        )))
    }

    /// The stage's probe of one sidecar identity.
    fn probe(
        &self,
        cache: &Mutex<ProbeCache>,
        sample: &Sample,
        copy: usize,
        store: &Arc<CountingStore>,
        predicates: &[ProbePredicate],
    ) -> Verdict {
        let probed = probe_sidecar(cache, &sample.key(copy), predicates, || {
            source(store, &sample.path, &self.handle)
        })
        .expect("the probe succeeds");
        assert_eq!(probed.load_error, None);
        probed.verdict
    }
}

fn predicate(field: &str, values: &[&str]) -> Vec<ProbePredicate> {
    vec![ProbePredicate {
        field: field.to_string(),
        values: values.iter().map(|value| value.to_string()).collect(),
        composite_fallback: true,
    }]
}

/// (bytes, sections) the cache accounts as held, checked against the bodies
/// in it.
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

/// xorshift64: deterministic and dependency-free.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn hex(&mut self, chars: usize) -> String {
        let mut out = String::with_capacity(chars);
        while out.len() < chars {
            out.push_str(&format!("{:016x}", self.next()));
        }
        out.truncate(chars);
        out
    }
}

/// `count` values of `field` taken from evenly spaced rows of the data file.
fn present_values(reader: &VixReader, field: &str, count: usize) -> Vec<String> {
    let rows = reader.row_count();
    let step = (rows / count as u64).max(1);
    let ids: Vec<u64> = (0..count as u64)
        .map(|i| i * step)
        .filter(|row| *row < rows)
        .collect();
    let array = reader
        .read_docs_column_rows(field, &ids)
        .expect("docs column readable");
    let array = arrow::compute::cast(&array, &arrow::datatypes::DataType::Utf8).expect("utf8");
    let strings = array.as_string::<i32>();
    (0..strings.len())
        .filter(|i| !strings.is_null(*i))
        .map(|i| strings.value(i).to_string())
        .collect()
}

fn fnv(digest: &mut u64, bit: bool) {
    *digest ^= u64::from(bit) + 1;
    *digest = digest.wrapping_mul(0x100000001b3);
}

/// What `probe` answers for every value alone and then for the present and
/// absent values interleaved, 16 at a time.
struct Answers {
    digest: u64,
    present_hits: usize,
    absent_hits: usize,
    no_info: usize,
    batch_hits: usize,
    /// One entry per probe, in order.
    hits: Vec<Option<Vec<bool>>>,
}

fn answers(
    present: &[String],
    absent: &[String],
    mut probe: impl FnMut(&[&[u8]]) -> Option<Vec<bool>>,
) -> Answers {
    let mut out = Answers {
        digest: 0xcbf29ce484222325,
        present_hits: 0,
        absent_hits: 0,
        no_info: 0,
        batch_hits: 0,
        hits: Vec::new(),
    };
    for (values, of_present) in [(present, true), (absent, false)] {
        for value in values {
            let hits = probe(&[value.as_bytes()]);
            match &hits {
                None => {
                    out.no_info += 1;
                    fnv(&mut out.digest, false);
                    fnv(&mut out.digest, false);
                }
                Some(hits) => {
                    fnv(&mut out.digest, true);
                    fnv(&mut out.digest, hits[0]);
                    if of_present {
                        out.present_hits += usize::from(hits[0]);
                    } else {
                        out.absent_hits += usize::from(hits[0]);
                    }
                }
            }
            out.hits.push(hits);
        }
    }
    let mixed: Vec<&String> = present
        .iter()
        .zip(absent)
        .flat_map(|(present, absent)| [present, absent])
        .collect();
    for chunk in mixed.chunks(16) {
        let values: Vec<&[u8]> = chunk.iter().map(|value| value.as_bytes()).collect();
        let hits = probe(&values);
        match &hits {
            None => fnv(&mut out.digest, false),
            Some(hits) => {
                for hit in hits {
                    fnv(&mut out.digest, *hit);
                    out.batch_hits += usize::from(*hit);
                }
            }
        }
        out.hits.push(hits);
    }
    out
}

/// The stage verdict of one predicate whose values answered `hits`.
fn verdict_of(hits: &Option<Vec<bool>>) -> Verdict {
    match hits {
        None => Verdict::NoInfo,
        Some(hits) if hits.iter().any(|hit| *hit) => Verdict::Hit,
        Some(_) => Verdict::Drop,
    }
}

fn rss_bytes() -> u64 {
    let statm = std::fs::read_to_string("/proc/self/statm").expect("statm");
    let pages: u64 = statm
        .split_whitespace()
        .nth(1)
        .and_then(|pages| pages.parse().ok())
        .expect("resident pages");
    pages * 4096
}

fn ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

#[test]
#[ignore = "diagnostic; run with FILE_BLOOM_SAMPLES set"]
fn file_bloom_probe_reads() {
    let paths = std::env::var("FILE_BLOOM_SAMPLES").expect("FILE_BLOOM_SAMPLES");
    let tail: u64 = env_or("FILE_BLOOM_TAIL", 786_432);
    vortex_index::set_tail_fetch_size(tail);
    let fields: Vec<String> = std::env::var("FILE_BLOOM_FIELDS")
        .unwrap_or_else(|_| "trace_id,span_id".to_string())
        .split(',')
        .map(str::to_string)
        .collect();
    let table_only = std::env::var("FILE_BLOOM_TABLE_ONLY").is_ok();
    let following: usize = 200;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let bench = Bench {
        handle: runtime.handle().clone(),
        fetch_gate: config::get_config().common.vix_fetch_max_bytes,
    };
    let default_bound = 256 * MIB;
    println!(
        "fetch gate (ZO_VIX_FETCH_MAX_BYTES resolved) = {} bytes, fetch concurrency \
         (ZO_VIX_FETCH_CONCURRENCY) = {}, eager tail = {tail} bytes, held bound in the \
         per-probe runs = {default_bound} bytes",
        bench.fetch_gate,
        config::get_config().common.vix_fetch_concurrency,
    );

    let mut samples = Vec::new();
    for path in paths.split(',') {
        let path = PathBuf::from(path);
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        let size = std::fs::metadata(&path).unwrap().len();
        println!("\n=== {name} ({size} bytes)");

        // -- the view: open cost and section table
        let store = CountingStore::new();
        let started = Instant::now();
        let view = FileBloomProbe::open_sidecar(source(&store, &path, &bench.handle))
            .expect("sidecar opens");
        let (gets, bytes) = store.snapshot();
        println!(
            "open: {gets} physical reads, {bytes} bytes, {:.3} ms; has_blob={} \
             columns_complete={} layout_gen={} partial_fields={} view retained_bytes={}",
            ms(started),
            view.has_blob(),
            view.columns_complete(),
            view.layout_gen(),
            view.partial_fields().len(),
            view.retained_bytes(),
        );
        let total: u64 = view
            .sections()
            .iter()
            .map(|section| u64::from(section.num_blocks) * 32)
            .sum();
        println!("sections: {} (bodies {total} bytes)", view.sections().len());
        for section in view.sections() {
            println!(
                "  section field={:?} num_blocks={} n_items={} bytes={}",
                section.field,
                section.num_blocks,
                section.n_items,
                u64::from(section.num_blocks) * 32
            );
        }
        for field in ["trace_id", "span_id", "reference.parent_span_id"] {
            println!(
                "  field {field}: own section={} has_field={:?} partial={}",
                view.sections().iter().any(|section| section.field == field),
                view.has_field(field),
                view.partial_fields().contains(field),
            );
        }
        if table_only {
            continue;
        }
        let section = view
            .sections()
            .iter()
            .find(|section| section.field == vortex_index::bloom::COMPOSITE_BLOOM_FIELD)
            .map(|section| section.num_blocks as usize * 32)
            .expect("the samples answer their bloom-only fields from a composite section");
        let sample = Sample {
            name,
            path,
            size,
            section,
        };

        // -- present values from the data file's docs column
        let plain = CountingStore::new();
        let reader = VixReader::open_ranged_with_index(
            source(&plain, &sample.path.with_extension("vix"), &bench.handle),
            Some(source(&plain, &sample.path, &bench.handle)),
        )
        .expect("pair opens");
        println!("rows={}", reader.row_count());

        for field in &fields {
            let width = if field == "trace_id" { 32 } else { 16 };

            // -- 1 first probe + N following probes of random absent values
            for (mode, bound) in [("per block (bound 0)", 0), ("held", default_bound)] {
                for delay in [0u64, 40, 100] {
                    let store = CountingStore::new();
                    let cache = bench.cache(bound);
                    bench.probe(&cache, &sample, 0, &store, &[]); // open only
                    store.delay(delay);
                    let mut rng = Rng(0x9E3779B97F4A7C15 ^ (field.len() as u64) << 32 ^ 7);
                    let (gets0, bytes0) = store.snapshot();
                    let started = Instant::now();
                    let value = rng.hex(width);
                    let first =
                        bench.probe(&cache, &sample, 0, &store, &predicate(field, &[&value]));
                    let first_ms = ms(started);
                    let (gets1, bytes1) = store.snapshot();
                    let started = Instant::now();
                    let (mut hits, mut no_info) = (0usize, 0usize);
                    for _ in 0..following {
                        let value = rng.hex(width);
                        let predicates = predicate(field, &[&value]);
                        match bench.probe(&cache, &sample, 0, &store, &predicates) {
                            Verdict::Hit => hits += 1,
                            Verdict::Drop => {}
                            _ => no_info += 1,
                        }
                    }
                    let rest_ms = ms(started);
                    let (gets2, bytes2) = store.snapshot();
                    let (held_bytes, held_sections) = held(&cache);
                    println!(
                        "{mode} field={field} delay={delay}ms: first probe {} reads {} bytes \
                         {first_ms:.1} ms (verdict {first:?}); next {following} probes {} reads \
                         {} bytes {rest_ms:.1} ms (hits={hits} no_info={no_info}, max in flight \
                         {}); held {held_bytes} bytes in {held_sections} sections",
                        gets1 - gets0,
                        bytes1 - bytes0,
                        gets2 - gets1,
                        bytes2 - bytes1,
                        store.max_in_flight.load(Ordering::SeqCst),
                    );
                }
            }

            // -- verdicts over 10,000 values, half of them present: the
            // per-block path (the view's `probe`, as before this cache
            // existed) against held sections
            let present = present_values(&reader, field, 5_000);
            let mut rng = Rng(0xD1B54A32D192ED03 ^ field.len() as u64);
            let absent: Vec<String> = (0..present.len()).map(|_| rng.hex(width)).collect();

            let store = CountingStore::new();
            let view = FileBloomProbe::open_sidecar(source(&store, &sample.path, &bench.handle))
                .expect("sidecar opens");
            let per_block = answers(&present, &absent, |values| {
                view.probe(field, values, true).expect("probe")
            });
            let (gets, bytes) = store.snapshot();
            println!(
                "verdicts per block field={field}: {} present values -> {} hits, {} absent \
                 values -> {} hits, no_info={}, batched(16) hits={}, digest={:016x} ({gets} \
                 reads, {bytes} bytes, the open included)",
                present.len(),
                per_block.present_hits,
                absent.len(),
                per_block.absent_hits,
                per_block.no_info,
                per_block.batch_hits,
                per_block.digest,
            );

            let store = CountingStore::new();
            let cache = bench.cache(default_bound);
            let key = sample.key(0);
            bench.probe(&cache, &sample, 0, &store, &[]); // open only
            let view = cache.lock().get(&key).expect("the view is cached");
            let bodies = CachedBodies {
                cache: &cache,
                key: &key,
            };
            let from_memory = answers(&present, &absent, |values| {
                let (hits, read) = view
                    .probe_with(field, values, true, &bodies)
                    .expect("probe");
                if let ProbeRead::Loaded { section, body } = read {
                    cache.lock().hold(&key, section, body);
                }
                hits
            });
            let (gets, bytes) = store.snapshot();
            println!(
                "verdicts held      field={field}: {} present values -> {} hits, {} absent \
                 values -> {} hits, no_info={}, batched(16) hits={}, digest={:016x} ({gets} \
                 reads, {bytes} bytes, the open included)",
                present.len(),
                from_memory.present_hits,
                absent.len(),
                from_memory.absent_hits,
                from_memory.no_info,
                from_memory.batch_hits,
                from_memory.digest,
            );
            assert_eq!(per_block.digest, from_memory.digest);
            assert!(per_block.hits == from_memory.hits);

            // ... and the verdicts of the stage from held sections
            let mut probes = 0usize;
            let singles = present
                .iter()
                .chain(&absent)
                .map(|value| vec![value.as_str()]);
            let mixed: Vec<&str> = present
                .iter()
                .zip(&absent)
                .flat_map(|(present, absent)| [present.as_str(), absent.as_str()])
                .collect();
            let batches = mixed.chunks(16).map(|chunk| chunk.to_vec());
            for (values, expected) in singles.chain(batches).zip(&per_block.hits) {
                let verdict = bench.probe(&cache, &sample, 0, &store, &predicate(field, &values));
                assert!(verdict == verdict_of(expected), "probe {probes}");
                probes += 1;
            }
            assert_eq!(probes, per_block.hits.len());
            assert_eq!(store.snapshot(), (gets, bytes), "held: no further read");
            println!(
                "verdicts stage     field={field}: {probes} probes from held sections equal \
                 the per-block verdicts, 0 reads"
            );
        }

        // -- what is held against what is accounted
        let store = CountingStore::new();
        let cache = bench.cache(default_bound);
        let absent = predicate("trace_id", &["absent"]);
        bench.probe(&cache, &sample, 0, &store, &absent);
        let accounted = held(&cache);
        let bodies = cache
            .lock()
            .held
            .lru
            .remove(&sample.key(0))
            .expect("a held sidecar")
            .bodies;
        let lengths: usize = bodies.iter().map(|(_, body)| body.len()).sum();
        let unique = bodies.iter().all(|(_, body)| body.is_unique());
        let capacity: usize = bodies
            .into_iter()
            .map(|(_, body)| {
                body.try_into_mut()
                    .map(|owned| owned.capacity())
                    .expect("the cache is the only owner of a held body")
            })
            .sum();
        println!(
            "accounting: cache accounts {} bytes in {} sections; bodies held: {lengths} bytes \
             of length, {capacity} bytes of allocation, sole owner of every allocation: {unique}",
            accounted.0, accounted.1
        );
        assert_eq!((accounted.0, accounted.0), (lengths, capacity));
        assert!(unique);

        // -- resident memory of 32 identities of this sidecar
        let copies = 32;
        let store = CountingStore::new();
        let cache = bench.cache(1024 * MIB);
        for copy in 0..copies {
            bench.probe(&cache, &sample, copy, &store, &[]); // open only
        }
        let opened = rss_bytes();
        for copy in 0..copies {
            bench.probe(&cache, &sample, copy, &store, &absent);
        }
        let loaded = rss_bytes();
        let accounted = held(&cache);
        drop(cache);
        let released = rss_bytes();
        println!(
            "resident memory: {copies} identities hold {} accounted bytes in {} sections; \
             process RSS {opened} -> {loaded} bytes (+{}) with them, {released} after their \
             release (-{})",
            accounted.0,
            accounted.1,
            loaded.saturating_sub(opened),
            loaded.saturating_sub(released),
        );

        // -- two and eight first probes of one new sidecar at the same moment
        for threads in [2usize, 8] {
            let store = CountingStore::new();
            let cache = bench.cache(default_bound);
            bench.probe(&cache, &sample, 0, &store, &[]); // open only
            store.delay(40);
            let before = store.snapshot();
            let start = std::sync::Barrier::new(threads);
            let started = Instant::now();
            std::thread::scope(|scope| {
                for thread in 0..threads {
                    let (bench, cache, sample, store, start) =
                        (&bench, &cache, &sample, &store, &start);
                    scope.spawn(move || {
                        start.wait();
                        let value = format!("absent-{thread}");
                        bench.probe(cache, sample, 0, store, &predicate("trace_id", &[&value]));
                    });
                }
            });
            let wall = ms(started);
            let after = store.snapshot();
            let (held_bytes, held_sections) = held(&cache);
            println!(
                "concurrent first probes: {threads} at once, 40 ms per read: {} reads {} bytes \
                 {wall:.1} ms; held {held_bytes} bytes in {held_sections} sections",
                after.0 - before.0,
                after.1 - before.1,
            );
        }
        samples.push(sample);
    }
    if table_only {
        return;
    }

    // -- a bound smaller than the files need: 8 identities of every sample,
    // probed in turn, three rounds
    let copies = 8;
    let files: Vec<(&Sample, usize)> = (0..copies)
        .flat_map(|copy| samples.iter().map(move |sample| (sample, copy)))
        .collect();
    let needed: usize = files.iter().map(|(sample, _)| sample.section).sum();
    let largest = samples.iter().map(|sample| sample.section).max().unwrap();
    // the largest section is exactly at the per-section limit of this bound
    let bound = (largest * SECTION_SHARE_OF_HELD).min(needed * 4 / 5);
    println!(
        "\n=== bound: {} identities need {needed} bytes; bound {bound} bytes (per-section \
         limit {} bytes)",
        files.len(),
        bound / SECTION_SHARE_OF_HELD
    );
    for (mode, bound, min_idle) in [
        ("nothing held (bound 0)", 0, HOLD_MIN_IDLE),
        (
            "held, files probed lately keep their sections",
            bound,
            HOLD_MIN_IDLE,
        ),
        (
            "held, least recently probed released at once",
            bound,
            Duration::ZERO,
        ),
        ("held, bound for all", needed, HOLD_MIN_IDLE),
    ] {
        let store = CountingStore::new();
        let cache = bench.cache(bound);
        cache.lock().held.min_idle = min_idle;
        for (sample, copy) in &files {
            bench.probe(&cache, sample, *copy, &store, &[]); // open only
        }
        for round in 0..3 {
            let value = format!("absent-{round}");
            let predicates = predicate("trace_id", &[&value]);
            let before = store.snapshot();
            let mut from_memory = 0usize;
            let mut loads = 0usize;
            for (sample, copy) in &files {
                let read = store.snapshot();
                bench.probe(&cache, sample, *copy, &store, &predicates);
                let (gets, bytes) = store.snapshot();
                match (gets - read.0, (bytes - read.1) as usize) {
                    (0, 0) => from_memory += 1,
                    (1, bytes) if bytes == sample.section => loads += 1,
                    _ => {}
                }
                let (held_bytes, _) = held(&cache);
                assert!(held_bytes <= bound, "the bound holds after every probe");
            }
            let after = store.snapshot();
            let (held_bytes, held_sections) = held(&cache);
            println!(
                "{mode}: round {round}: {} probes, {} reads {} bytes; {from_memory} from \
                 memory, {loads} loaded their section, {} read per block; held {held_bytes} \
                 bytes in {held_sections} sections",
                files.len(),
                after.0 - before.0,
                after.1 - before.1,
                files.len() - from_memory - loads,
            );
        }
        if min_idle.is_zero() {
            // a released sidecar loads its section again on its next probe
            let (sample, copy) = files
                .iter()
                .find(|(sample, copy)| cache.lock().held.lru.peek(&sample.key(*copy)).is_none())
                .expect("the bound is smaller than the files need");
            let before = store.snapshot();
            bench.probe(
                &cache,
                sample,
                *copy,
                &store,
                &predicate("trace_id", &["absent"]),
            );
            let after = store.snapshot();
            let (held_bytes, held_sections) = held(&cache);
            println!(
                "{mode}: next probe of a released sidecar: {} reads {} bytes (its section is \
                 {} bytes); held {held_bytes} bytes in {held_sections} sections",
                after.0 - before.0,
                after.1 - before.1,
                sample.section,
            );
            assert_eq!(
                (after.0 - before.0, (after.1 - before.1) as usize),
                (1, sample.section)
            );
        }
    }

    // -- the stage: every query probes all the files, some at a time
    let count: usize = env_or("FILE_BLOOM_STAGE_FILES", 200);
    let concurrency: usize = env_or("FILE_BLOOM_STAGE_CONCURRENCY", 64);
    let files: Vec<(&Sample, usize)> = (0..count)
        .map(|i| (&samples[i % samples.len()], i / samples.len()))
        .collect();
    let needed: usize = files.iter().map(|(sample, _)| sample.section).sum();
    println!(
        "\n=== stage: {count} files ({needed} bytes of sections), {concurrency} probes at a time"
    );
    for (mode, bound) in [
        ("nothing held (bound 0)", 0),
        ("held, default bound", default_bound),
        ("held, bound for all", needed),
    ] {
        for delay in [0u64, 40, 100] {
            let store = CountingStore::new();
            let cache = bench.cache(bound);
            for (sample, copy) in &files {
                bench.probe(&cache, sample, *copy, &store, &[]); // open only
            }
            store.delay(delay);
            let mut line = format!("{mode} delay={delay}ms:");
            for query in 0..4u64 {
                let value = Rng(0xA0761D6478BD642F ^ query).hex(32);
                let predicates = predicate("trace_id", &[&value]);
                let next = AtomicUsize::new(0);
                let before = store.snapshot();
                let started = Instant::now();
                std::thread::scope(|scope| {
                    for _ in 0..concurrency.min(files.len()) {
                        let (bench, cache, store, files, next, predicates) =
                            (&bench, &cache, &store, &files, &next, &predicates);
                        scope.spawn(move || {
                            loop {
                                let i = next.fetch_add(1, Ordering::SeqCst);
                                let Some((sample, copy)) = files.get(i) else {
                                    break;
                                };
                                bench.probe(cache, sample, *copy, store, predicates);
                            }
                        });
                    }
                });
                let wall = ms(started);
                let after = store.snapshot();
                line.push_str(&format!(
                    " query {query}: {} reads {} bytes {wall:.1} ms;",
                    after.0 - before.0,
                    after.1 - before.1
                ));
            }
            let (held_bytes, held_sections) = held(&cache);
            println!(
                "{line} at most {} reads in flight; held {held_bytes} bytes in {held_sections} \
                 sections",
                store.max_in_flight.load(Ordering::SeqCst)
            );
        }
    }
}
