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

//! Stage 2 of the bloom prune: files no group `.bf` covers yet.
//!
//! The assembler stamps `bloom_ver` per `(stream, hour)` bucket on the
//! compactor's cadence, skips the open hour, and every merge output starts
//! over at `bloom_ver = 0` — so the most recent hours of a stream are
//! exactly the files the group pass cannot see, and a needle lookup over
//! them used to fall through to a full scan (2026-09-28: 121 of 121 recent
//! traces files per follower, 2.4 TB, 12 s for 23 rows).
//!
//! Those files still carry the very same SBBF blocks inside their own
//! sidecar. This stage opens the sidecar footer once per immutable sidecar
//! identity (memoized), then answers each query from the filter section of
//! the predicate's field ([`FileBloomProbe`]): the first probe of a section
//! reads it whole, in one range, and keeps it in memory
//! (`ZO_VIX_FILE_BLOOM_CACHE_MAX_SIZE`); later probes of that file read
//! nothing. With that setting at 0, for a section over the per-section
//! limit, and while the bound is taken by files probed lately, every probe
//! is one batched fetch of the 32-byte blocks it addresses. Verdicts follow
//! the group pass: AND across predicates, OR within a predicate's values,
//! "no information" keeps the file. Any failure or a stage deadline keeps
//! the affected files — bloom is performance, not correctness.

use std::{
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

use bytes::Bytes;
use config::meta::stream::FileKey;
use futures::stream::{self, StreamExt};
use hashlink::LruCache;
use parking_lot::Mutex;
use vortex_index::{FileBloomProbe, ProbeRead, SectionBodies, VixRangeSource};

use super::Predicate;
use crate::vix::{
    reader_cache::ReaderCacheKey,
    source::{LadderRangeSource, ProbeError},
};

/// Section tables of recently opened sidecars, by immutable sidecar identity
/// (data file, index generation, index size). An entry is normally a few
/// hundred bytes — blob offsets and field names, never a filter body — but a
/// blob that crosses the sidecar's eager-tail boundary pins that tail copy,
/// so the cache is bounded by accounted bytes, LRU-evicted. A sidecar
/// without a bloom blob is cached too (its `fields` table still answers
/// presence), so pre-capability files are not re-opened on every query.
const PROBE_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;
static PROBE_CACHE: LazyLock<Mutex<ProbeCache>> = LazyLock::new(|| {
    let cfg = config::get_config();
    Mutex::new(ProbeCache::new(HeldSections::published(
        cfg.limit.vix_file_bloom_cache_max_size,
        cfg.common.vix_fetch_max_bytes,
    )))
});

/// The views and, beside them, the filter section bodies of those views
/// that probes loaded ([`HeldSections`]). The two have separate byte bounds:
/// the views keep the one they always had, so that megabyte bodies never
/// push out kilobyte views whose loss costs an open, and so that holding no
/// body is this cache as it was. A body never outlives its view's entry.
struct ProbeCache {
    lru: LruCache<ReaderCacheKey, (Arc<FileBloomProbe>, usize)>,
    total: usize,
    held: HeldSections,
}

impl ProbeCache {
    fn new(held: HeldSections) -> Self {
        Self {
            lru: LruCache::new_unbounded(),
            total: 0,
            held,
        }
    }

    fn get(&mut self, key: &ReaderCacheKey) -> Option<Arc<FileBloomProbe>> {
        self.lru.get(key).map(|(probe, _)| Arc::clone(probe))
    }

    fn insert(&mut self, key: ReaderCacheKey, probe: Arc<FileBloomProbe>) {
        let bytes =
            std::mem::size_of::<ReaderCacheKey>() + key.file().len() + probe.retained_bytes();
        if bytes > PROBE_CACHE_MAX_BYTES {
            return; // never worth pinning; re-opened on demand
        }
        // A replaced view takes its bodies with it, like an evicted one.
        self.held.release(&key);
        if let Some((_, old)) = self.lru.insert(key, (probe, bytes)) {
            self.total -= old;
        }
        self.total += bytes;
        while self.total > PROBE_CACHE_MAX_BYTES {
            match self.lru.remove_lru() {
                Some((evicted_key, (_, evicted))) => {
                    self.total -= evicted;
                    self.held.release(&evicted_key);
                }
                None => break,
            }
        }
    }

    /// Whether a section body of `bytes` of the sidecar `key` is to be read
    /// whole and held: only for a sidecar whose view is cached.
    fn admits(&self, key: &ReaderCacheKey, bytes: usize) -> bool {
        self.held.admits(key, bytes) && self.lru.peek(key).is_some()
    }

    /// Hold a section body a probe read. It is dropped when the sidecar's
    /// view left the cache in the meantime.
    fn hold(&mut self, key: &ReaderCacheKey, section: usize, body: Bytes) {
        if self.lru.peek(key).is_some() {
            self.held.hold(key, section, body);
        }
    }
}

/// A section body is held only up to this share of the bytes that may be
/// held: every section saves the same read, so a large one buys the least
/// per byte, and eight files always fit.
const SECTION_SHARE_OF_HELD: usize = 8;
/// ... and only up to this share of the fetch byte gate
/// (`ZO_VIX_FETCH_MAX_BYTES`): its load is ONE range, which the gate refuses
/// outright above its size and admits one at a time near it.
const SECTION_SHARE_OF_FETCH_GATE: usize = 8;
/// A sidecar probed within this time keeps its sections when another
/// sidecar's section needs their room; that section is then not loaded and
/// its blocks are read as if nothing were held. Every query probes all the
/// files without a `.bf` in turn: when their sections exceed the bound,
/// releasing the least recently probed for each next one would reload every
/// section on every query (megabytes per probe where the addressed blocks
/// cost less), and no probe would ever be answered from memory.
const HOLD_MIN_IDLE: Duration = Duration::from_secs(60);

/// The section bodies held for one sidecar.
struct HeldSidecar {
    /// (position in the view's section table, body)
    bodies: Vec<(usize, Bytes)>,
    /// When a probe last read from or added to them.
    probed: Instant,
}

impl HeldSidecar {
    fn bytes(&self) -> usize {
        self.bodies.iter().map(|(_, body)| body.len()).sum()
    }
}

/// Filter section bodies by sidecar, bounded by their bytes: the bodies of
/// the least recently probed sidecar go first. What is accounted is what is
/// here: every body owns exactly its `len()` bytes
/// ([`ProbeRead::Loaded`]) and sits in this map and nowhere else.
struct HeldSections {
    lru: LruCache<ReaderCacheKey, HeldSidecar>,
    bytes: usize,
    sections: usize,
    /// 0: nothing is held.
    max_bytes: usize,
    /// Largest body worth holding.
    max_section: usize,
    /// See [`HOLD_MIN_IDLE`].
    min_idle: Duration,
    /// Whether these are the process's bodies, whose totals are the gauges.
    published: bool,
}

impl HeldSections {
    fn new(max_bytes: usize, fetch_gate: usize) -> Self {
        Self {
            lru: LruCache::new_unbounded(),
            bytes: 0,
            sections: 0,
            max_bytes,
            max_section: (max_bytes / SECTION_SHARE_OF_HELD)
                .min(fetch_gate / SECTION_SHARE_OF_FETCH_GATE),
            min_idle: HOLD_MIN_IDLE,
            published: false,
        }
    }

    fn published(max_bytes: usize, fetch_gate: usize) -> Self {
        Self {
            published: true,
            ..Self::new(max_bytes, fetch_gate)
        }
    }

    /// Whether a section body of `bytes` of the sidecar `key` may be held:
    /// it is within the per-section limit, and there is room for it, or
    /// there will be once the least recently probed other sidecars, as many
    /// as have to go, are released, all of them last probed
    /// [`HOLD_MIN_IDLE`] ago or earlier.
    fn admits(&self, key: &ReaderCacheKey, bytes: usize) -> bool {
        if bytes == 0 || bytes > self.max_section {
            return false;
        }
        let mut over = (self.bytes + bytes).saturating_sub(self.max_bytes);
        for (other, held) in self.lru.iter() {
            if over == 0 {
                break;
            }
            if other == key {
                continue;
            }
            if held.probed.elapsed() < self.min_idle {
                return false;
            }
            over = over.saturating_sub(held.bytes());
        }
        // still over: the other sections of `key` itself take the room
        over == 0
    }

    /// The held body of `section` of the sidecar `key`; a hit makes the
    /// sidecar the most recently probed.
    fn get(&mut self, key: &ReaderCacheKey, section: usize) -> Option<Bytes> {
        let held = self.lru.get_mut(key)?;
        let body = held
            .bodies
            .iter()
            .find(|(held, _)| *held == section)
            .map(|(_, body)| body.clone())?;
        held.probed = Instant::now();
        Some(body)
    }

    /// Hold `body`, then release least recently probed sidecars until the
    /// bound holds again. Dropped when [`Self::admits`] no longer admits it
    /// (other probes took the room meanwhile) or another probe held the same
    /// section first.
    fn hold(&mut self, key: &ReaderCacheKey, section: usize, body: Bytes) {
        if !self.admits(key, body.len()) {
            return;
        }
        if self.lru.get(key).is_none() {
            let held = HeldSidecar {
                bodies: Vec::new(),
                probed: Instant::now(),
            };
            self.lru.insert(key.clone(), held);
        }
        let held = self.lru.get_mut(key).expect("present or just inserted");
        if held.bodies.iter().any(|(held, _)| *held == section) {
            return;
        }
        held.probed = Instant::now();
        self.bytes += body.len();
        self.sections += 1;
        held.bodies.push((section, body));
        // `key` is now the most recently probed, and what `admits` counted
        // on releasing is enough: its own bodies stay.
        while self.bytes > self.max_bytes {
            match self.lru.remove_lru() {
                Some((_, released)) => self.forget(&released),
                None => break,
            }
        }
        self.publish();
    }

    /// Drop every body of the sidecar `key`.
    fn release(&mut self, key: &ReaderCacheKey) {
        if let Some(released) = self.lru.remove(key) {
            self.forget(&released);
            self.publish();
        }
    }

    fn forget(&mut self, released: &HeldSidecar) {
        self.bytes -= released.bytes();
        self.sections -= released.bodies.len();
    }

    fn publish(&self) {
        if !self.published {
            return;
        }
        config::metrics::VIX_FILE_BLOOM_RESIDENT_BYTES
            .with_label_values::<&str>(&[])
            .set(self.bytes as i64);
        config::metrics::VIX_FILE_BLOOM_RESIDENT_SECTIONS
            .with_label_values::<&str>(&[])
            .set(self.sections as i64);
    }
}

/// The bodies `cache` holds for the sidecar `key`, as one probe sees them.
struct CachedBodies<'a> {
    cache: &'a Mutex<ProbeCache>,
    key: &'a ReaderCacheKey,
}

impl SectionBodies for CachedBodies<'_> {
    fn held(&self, index: usize) -> Option<Bytes> {
        self.cache.lock().held.get(self.key, index)
    }

    fn load(&self, bytes: usize) -> bool {
        self.cache.lock().admits(self.key, bytes)
    }
}

/// Wall-clock the stage may hold a query. Files still unprobed at the
/// deadline are kept; a probe that had started finishes in the background
/// and warms the cache for the next query, one still queued never runs.
const STAGE_BUDGET: Duration = Duration::from_secs(2);

/// One stage run over the files without a `.bf`.
#[derive(Debug, Default)]
pub(super) struct Outcome {
    pub kept: Vec<FileKey>,
    /// Proven absent by an authoritative filter.
    pub dropped: usize,
    /// Proven absent by the sidecar's licensed column set: the file has no
    /// column for a predicate's field (B2 presence; no block read).
    pub dropped_absent: usize,
    /// Kept: every predicate answered "maybe".
    pub hit: usize,
    /// Kept: at least one predicate had no filter in the file.
    pub no_info: usize,
    /// Kept: the sidecar carries no bloom blob (pre-capability file).
    pub no_blob: usize,
    /// Kept: no sidecar at all (index-off L0).
    pub no_sidecar: usize,
    /// Kept: open or fetch failed.
    pub failed: usize,
    /// Kept: not probed before the stage deadline.
    pub timed_out: usize,
    pub took: Duration,
}

impl Outcome {
    fn record(&self) {
        for (outcome, count) in [
            ("dropped", self.dropped),
            ("dropped_absent", self.dropped_absent),
            ("hit", self.hit),
            ("no_info", self.no_info),
            ("no_blob", self.no_blob),
            ("no_sidecar", self.no_sidecar),
            ("failed", self.failed),
            ("timed_out", self.timed_out),
        ] {
            if count > 0 {
                config::metrics::VIX_FILE_BLOOM_PROBE_FILES_TOTAL
                    .with_label_values(&[outcome])
                    .inc_by(count as u64);
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Drop,
    /// The file provably lacks a predicate's column (presence).
    DropAbsent,
    Hit,
    NoInfo,
    NoBlob,
    NoSidecar,
}

/// One file's verdict, and the error of a whole-section read that failed on
/// the way to it (the verdict then comes from the addressed blocks).
struct Probed {
    verdict: Verdict,
    load_error: Option<String>,
}

impl From<Verdict> for Probed {
    fn from(verdict: Verdict) -> Self {
        Self {
            verdict,
            load_error: None,
        }
    }
}

enum ProbeResult {
    Verdict(Probed),
    Failed(String),
    TimedOut,
}

/// The predicate shape the blocking probe needs, owned so it can cross into
/// the blocking pool once per stage.
struct ProbePredicate {
    field: String,
    values: Vec<String>,
    composite_fallback: bool,
}

/// Only the sidecar identity crosses into the blocking task; the `FileKey`
/// stays with the caller so a deadline or failure keeps it intact.
struct Target {
    key: String,
    account: String,
    index_generation: i64,
    index_size: i64,
}

impl Target {
    fn of(file: &FileKey) -> Self {
        Self {
            key: file.key.clone(),
            account: file.account.clone(),
            index_generation: file.meta.index_generation,
            index_size: file.meta.index_size,
        }
    }
}

/// Probe every file against `predicates`, `concurrency` sidecars at a time.
pub(super) async fn probe_files(
    trace_id: &str,
    files: Vec<FileKey>,
    predicates: &[Predicate],
    concurrency: usize,
) -> Outcome {
    let started = Instant::now();
    let deadline = tokio::time::Instant::now() + STAGE_BUDGET;
    let predicates: Arc<[ProbePredicate]> = predicates
        .iter()
        .map(|p| ProbePredicate {
            field: p.field.clone(),
            values: p.values.clone(),
            composite_fallback: p.composite_fallback,
        })
        .collect();
    let handle = tokio::runtime::Handle::current();
    let mut outcome = Outcome {
        kept: Vec::with_capacity(files.len()),
        ..Outcome::default()
    };
    let results: Vec<(FileKey, ProbeResult)> = stream::iter(files)
        .map(|file| {
            let predicates = Arc::clone(&predicates);
            let handle = handle.clone();
            let target = Target::of(&file);
            async move {
                if tokio::time::Instant::now() >= deadline {
                    return (file, ProbeResult::TimedOut);
                }
                let probe = crate::vix::source::run_probe(Some(deadline), move || {
                    probe_one(&target, &predicates, handle)
                });
                let result = match probe.await {
                    Err(ProbeError::Deadline) => ProbeResult::TimedOut,
                    Err(join @ ProbeError::Join(_)) => ProbeResult::Failed(join.to_string()),
                    Ok(Err(e)) => ProbeResult::Failed(format!("{e:#}")),
                    Ok(Ok(probed)) => ProbeResult::Verdict(probed),
                };
                (file, result)
            }
        })
        .buffer_unordered(concurrency.max(1))
        .collect()
        .await;
    let mut first_error: Option<(String, String)> = None;
    let mut load_failures = 0usize;
    let mut first_load_error: Option<(String, String)> = None;
    for (file, result) in results {
        match result {
            ProbeResult::Verdict(Probed {
                verdict,
                load_error,
            }) => {
                if let Some(error) = load_error {
                    load_failures += 1;
                    first_load_error.get_or_insert_with(|| (file.key.clone(), error));
                }
                match verdict {
                    Verdict::Drop => outcome.dropped += 1,
                    Verdict::DropAbsent => outcome.dropped_absent += 1,
                    kept => {
                        match kept {
                            Verdict::Hit => outcome.hit += 1,
                            Verdict::NoInfo => outcome.no_info += 1,
                            Verdict::NoBlob => outcome.no_blob += 1,
                            Verdict::NoSidecar => outcome.no_sidecar += 1,
                            Verdict::Drop | Verdict::DropAbsent => {
                                unreachable!("handled above")
                            }
                        }
                        outcome.kept.push(file);
                    }
                }
            }
            ProbeResult::Failed(error) => {
                outcome.failed += 1;
                log::debug!(
                    "[trace_id {trace_id}] search->bloom: per-file probe of {} failed, keeping it: {error}",
                    file.key
                );
                first_error.get_or_insert_with(|| (file.key.clone(), error));
                outcome.kept.push(file);
            }
            ProbeResult::TimedOut => {
                outcome.timed_out += 1;
                outcome.kept.push(file);
            }
        }
    }
    if let Some((key, error)) = first_error {
        log::warn!(
            "[trace_id {trace_id}] search->bloom: {} per-file bloom probes failed (files kept), first `{key}`: {error}",
            outcome.failed
        );
    }
    if let Some((key, error)) = first_load_error {
        log::warn!(
            "[trace_id {trace_id}] search->bloom: {load_failures} per-file bloom section loads failed (answered from the addressed blocks instead), first `{key}`: {error}"
        );
    }
    outcome.took = started.elapsed();
    outcome.record();
    outcome
}

/// Open (or reuse) the sidecar's bloom view and run every predicate.
/// Blocking: ranged fetches run through `block_fetch` on this thread.
fn probe_one(
    target: &Target,
    predicates: &[ProbePredicate],
    handle: tokio::runtime::Handle,
) -> anyhow::Result<Probed> {
    if target.index_size <= 0 {
        return Ok(Verdict::NoSidecar.into());
    }
    let Some(sidecar_key) = config::vix_sidecar_key(&target.key, target.index_generation) else {
        return Ok(Verdict::NoSidecar.into());
    };
    let cache_key = ReaderCacheKey::new(
        target.key.clone(),
        target.index_generation,
        target.index_size,
    );
    probe_sidecar(&PROBE_CACHE, &cache_key, predicates, || {
        Arc::new(LadderRangeSource::new(
            target.account.clone(),
            &sidecar_key,
            target.index_size as u64,
            handle,
        ))
    })
}

/// [`probe_one`] on the sidecar of identity `cache_key`, with the views and
/// section bodies of `cache`; `source` is asked for only to open a sidecar
/// `cache` has no view of.
fn probe_sidecar(
    cache: &Mutex<ProbeCache>,
    cache_key: &ReaderCacheKey,
    predicates: &[ProbePredicate],
    source: impl FnOnce() -> Arc<dyn VixRangeSource>,
) -> anyhow::Result<Probed> {
    let cached = cache.lock().get(cache_key);
    let probe = match cached {
        Some(probe) => probe,
        None => {
            let opened = Arc::new(FileBloomProbe::open_sidecar(source())?);
            cache.lock().insert(cache_key.clone(), Arc::clone(&opened));
            opened
        }
    };
    // B2 presence first, no block read: a licensed `fields` table that
    // lacks the predicate's field proves the file holds no row for it.
    if predicates
        .iter()
        .any(|predicate| probe.has_field(&predicate.field) == Some(false))
    {
        return Ok(Verdict::DropAbsent.into());
    }
    if !probe.has_blob() {
        return Ok(Verdict::NoBlob.into());
    }
    let bodies = CachedBodies {
        cache,
        key: cache_key,
    };
    let mut any_no_info = false;
    let mut load_error = None;
    for predicate in predicates {
        let values: Vec<&[u8]> = predicate.values.iter().map(|v| v.as_bytes()).collect();
        let (hits, read) = probe.probe_with(
            &predicate.field,
            &values,
            predicate.composite_fallback,
            &bodies,
        )?;
        let source = match read {
            ProbeRead::None => None,
            ProbeRead::Memory => Some("memory"),
            ProbeRead::Loaded { section, body } => {
                cache.lock().hold(cache_key, section, body);
                Some("loaded")
            }
            ProbeRead::Blocks => Some("blocks"),
            ProbeRead::LoadFailed(error) => {
                load_error.get_or_insert_with(|| format!("{error:#}"));
                Some("load_failed")
            }
        };
        if let Some(source) = source {
            config::metrics::VIX_FILE_BLOOM_PROBE_READS_TOTAL
                .with_label_values(&[source])
                .inc();
        }
        match hits {
            None => any_no_info = true,
            Some(hits) => {
                if !hits.iter().any(|hit| *hit) {
                    return Ok(Probed {
                        verdict: Verdict::Drop,
                        load_error,
                    });
                }
            }
        }
    }
    Ok(Probed {
        verdict: if any_no_info {
            Verdict::NoInfo
        } else {
            Verdict::Hit
        },
        load_error,
    })
}

#[cfg(test)]
pub(super) fn probe_cache_len() -> usize {
    PROBE_CACHE.lock().lru.len()
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;
