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

//! Block-granular disk cache tier behind the whole-file disk cache.
//!
//! The whole-file tiers cache objects in full, but a query touches 2-3% of
//! a `.vix` data file (its Vortex footer plus the projected columns'
//! chunks) and ~2% of an index sidecar, so a whole-file fill moves 27-60x
//! the bytes the query reads (prod counters, 2026-10-10). This tier caches
//! exactly the block-aligned ranges that range reads miss, write-behind
//! from object storage: a cold read fetches the missing blocks (one GET per
//! contiguous run), assembles every requested range from what is in hand -
//! a range inside one fetched run is a zero-copy slice of it, a warm range
//! is one `pread` of present blocks, a range touching both is stitched into
//! one allocation of its length - and returns; it never reads a fill back
//! out of the file, which still has a hole where that fill has not landed.
//! The fetched runs go to a byte-bounded queue drained by [`FILL_WRITERS`]
//! blocking writers that `pwrite` them into the sparse file and only then
//! mark the blocks present.
//!
//! Back-pressure drops, never blocks: a fill whose bytes would push the
//! queue past `ZO_DISK_CACHE_BLOCK_FILL_QUEUE_SIZE` is not queued, its
//! blocks stay absent and a later reader fetches them again. The earlier
//! write-through design (`.215`, 2026-10-12) pinned prod's gp3 data volume
//! at its 4,096 IOPS (~800 MB/s of fills, util 86-90%) during a cold 7-day
//! point lookup, and the hit path's local preads queued behind those fills
//! took 105-120 ms; now a read waits on no write.
//!
//! On-disk layout: one sparse file per object under `<root>/<key>`, whose
//! logical length is the object's size; bytes `[0, object_size)` mirror the
//! object at identical offsets, holes where blocks were never fetched.
//! There is no per-fill durability machinery and no fsync/fdatasync
//! anywhere in this tier: a block is served only while the in-memory bitmap
//! marks it present, and a restart reconstructs that bitmap from the
//! filesystem's own hole map instead of from anything this tier wrote.
//!
//! Crash safety without fsync: on ext4 `data=ordered` and XFS, a range the
//! filesystem reports as data after a power loss holds the bytes that were
//! written; a write that never reached the disk is reported as a hole (an
//! unwritten or never-allocated extent), not as stale data. A process crash
//! keeps the dirty pages, so it loses nothing. Reconstruction (below) adopts
//! only blocks fully covered by data extents, so a root carried over a node
//! crash or onto another node (a reattached volume) stays trustworthy without
//! knowing whether the previous run shut down cleanly. A loop-device ext4
//! power-cut test adopted 16,521 blocks after 40 cuts, none of them wrong.
//!
//! Lineage: [`init`] parks a `.lineage` marker (layout, block size, kernel
//! boot id) in the root and wipes any root whose layout or block size
//! differs, or whose marker is missing, before the tier is reachable. The
//! boot id is recorded but not compared: it only keeps older binaries,
//! which do compare it, wiping a root that moved to another node. The marker
//! is a plain write, no fsync: a lost marker only causes a wipe, the safe
//! direction.
//!
//! Reconstruction: [`BlockCache::load`] walks the root and, per file, walks
//! `lseek(SEEK_DATA)`/`lseek(SEEK_HOLE)` from offset 0; a block is present
//! iff its whole byte range `[b*bs, min((b+1)*bs, object_size))` is covered
//! by data extents. A partially written block has a hole for its unwritten
//! tail, so it can never be adopted - only a block whose every page is
//! data is. [`init`] self-tests the root once (`.probe`) that the
//! filesystem reports holes at all; if it does not, the root is treated as
//! stale: the tier still works, it just starts empty after every restart.
//!
//! Locking: bucket indexes are touched only for O(1) map operations and
//! never held across IO or `await`; all file IO (`pread`/`pwrite`/unlink)
//! runs on the blocking pool outside the locks, so a slow disk or an
//! eviction sweep cannot stall unrelated readers - unlike the whole-file
//! tier, whose set-triggered GC unlinks files under its bucket write lock.
//! An evicted entry's file is unlinked by path after the entry left the
//! index; until that unlink ran, no entry is created or adopted for the key
//! (its reads are served uncached), so a successor never fills, then serves
//! the holes of, a file that is about to be deleted.
//! A reader opens the file by path too, so it re-checks its entry after the
//! read: bytes read once the entry was evicted may come from a successor's
//! recreated file and are discarded for a remote read.

use std::{
    collections::VecDeque,
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use config::{get_config, metrics, utils::hash::sum64_bytes};
use futures::{StreamExt, TryStreamExt, future::BoxFuture};
use hashbrown::HashMap;
use parking_lot::{Condvar, Mutex, RwLock};

use super::CacheStrategy;

/// Name of the lineage marker file inside the block cache root.
const LINEAGE_MARKER: &str = ".lineage";
/// On-disk layout generation recorded in the marker: a root whose marker
/// does not say this (or whose block size differs) is stale and wiped at
/// [`init`].
const LINEAGE_LAYOUT: &str = "block-sparse-v2";
/// Boot id written into the marker on platforms without one (non-Linux).
const NO_BOOT_ID: &str = "none";
/// Missing runs separated by at most this many bytes of present blocks are
/// fetched as one span (re-fetching the present blocks in between): request
/// count over bytes on object storage, like the object_store coalescer.
const COALESCE_GAP_BYTES: u64 = 1024 * 1024;

const FILL_CONCURRENCY: usize = 64;
const FILL_WRITERS: usize = 8;

/// A hit can promote an entry at most once per minute, including concurrent hits.
const TOUCH_INTERVAL_NANOS: u64 = 60_000_000_000;
const UNKNOWN_DATA_HOUR: i64 = i64::MIN;

static GLOBAL: OnceLock<Arc<BlockCache>> = OnceLock::new();

/// The process-wide tier, present when `ZO_DISK_CACHE_BLOCK_ENABLED` and the
/// disk cache are both on and [`init`] ran.
pub fn global() -> Option<&'static Arc<BlockCache>> {
    GLOBAL.get()
}

/// Stop the fill writers of the process-wide tier. They are blocking-pool
/// tasks of the runtime that ran [`init`], and dropping a runtime waits for
/// its blocking tasks; [`GLOBAL`] is never dropped, so [`BlockCache`]'s
/// `Drop` never closes their queue. Each writer finishes the fill it is
/// writing and exits; queued fills are dropped unwritten (their blocks stay
/// holes, which a restart never adopts). Call it once nothing reads through
/// the tier any more, before that runtime is dropped.
pub fn shutdown() {
    if let Some(cache) = GLOBAL.get() {
        cache.fills.close();
    }
}

pub async fn init() -> Result<(), anyhow::Error> {
    let cfg = get_config();
    if !cfg.disk_cache.enabled || !cfg.disk_cache.block_enabled {
        return Ok(());
    }
    let root = PathBuf::from(format!("{}blocks/", cfg.common.data_cache_dir));
    let block_size = cfg.disk_cache.block_size as u64;
    // Synchronously, before `GLOBAL.set` makes the tier reachable: a root
    // with another layout or block size must never serve a byte.
    prepare_root(&root, block_size, read_boot_id().as_deref())?;
    let per_bucket = cfg.disk_cache.block_max_size as u64;
    let cache = BlockCache::new_with_direct_io(
        root,
        block_size,
        per_bucket,
        release_size(per_bucket, cfg.disk_cache.block_release_percent, block_size),
        cfg.disk_cache.effective_block_strategy(),
        cfg.disk_cache.bucket_num,
        cfg.disk_cache.block_fill_queue_size as u64,
        cfg.disk_cache.block_direct_io,
    );
    if GLOBAL.set(Arc::clone(&cache)).is_err() {
        return Ok(());
    }
    let observed = Arc::downgrade(&cache);
    tokio::task::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(15));
        loop {
            interval.tick().await;
            let Some(cache) = observed.upgrade() else {
                break;
            };
            cache.update_bucket_usage_metrics();
        }
    });
    tokio::task::spawn(async move {
        log::info!("Loading disk block cache start");
        match cache.load().await {
            Ok(entries) => log::info!("Loading disk block cache done, entries: {entries}"),
            Err(e) => log::error!("load disk block cache error: {e}"),
        }
    });
    Ok(())
}

fn release_size(per_bucket: u64, percent: usize, block_size: u64) -> u64 {
    assert!(
        (1..=50).contains(&percent),
        "validated block release percentage"
    );
    let bytes = u64::try_from(u128::from(per_bucket) * percent as u128 / 100)
        .expect("a validated percentage cannot exceed the bucket capacity");
    bytes.max(block_size)
}

/// The kernel's boot id, recorded in the lineage marker for diagnostics and
/// for older binaries: Linux exposes it at `/proc/sys/kernel/random/boot_id`.
/// Elsewhere there is none.
#[cfg(target_os = "linux")]
fn read_boot_id() -> Option<String> {
    let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let id = id.trim();
    (!id.is_empty()).then(|| id.to_string())
}

#[cfg(not(target_os = "linux"))]
fn read_boot_id() -> Option<String> {
    None
}

/// What [`prepare_root`] did to the root: whether it was recreated, and
/// whether the filesystem reports holes (`false` also off unix, where
/// [`BlockCache::load`] adopts nothing anyway).
#[derive(Debug)]
pub struct RootState {
    pub recreated: bool,
    pub hole_reporting: bool,
}

/// Make `root` usable from this process: wipe it when its lineage marker
/// is missing or its layout or block size disagrees, write the current
/// marker (with this boot's id), then self-test that the filesystem reports
/// holes - without that, [`BlockCache::load`] could adopt blocks that were
/// never written.
///
/// Wiping renames the root to `<parent>/<name>.stale-<unix_nanos>` and
/// removes it on the blocking pool, so a big root never blocks startup.
/// Needs a Tokio runtime for that removal.
fn prepare_root(root: &Path, block_size: u64, boot_id: Option<&str>) -> std::io::Result<RootState> {
    let mut recreated = false;
    if root.exists() {
        if let Some(reason) = stale_reason(root, block_size) {
            wipe_root(root, &reason)?;
            recreated = true;
        }
    } else {
        log::info!("[BlockCache] creating block cache root {}", root.display());
    }
    std::fs::create_dir_all(root)?;
    write_lineage(root, block_size, boot_id)?;
    #[cfg(unix)]
    let hole_reporting = match hole_probe(root) {
        Ok(true) => true,
        Ok(false) => {
            log::warn!(
                "[BlockCache] {} does not report holes (SEEK_DATA/SEEK_HOLE); wiping it: the block cache starts empty after every restart",
                root.display()
            );
            wipe_root(root, "the filesystem does not report holes")?;
            recreated = true;
            std::fs::create_dir_all(root)?;
            write_lineage(root, block_size, boot_id)?;
            false
        }
        Err(e) => {
            log::warn!(
                "[BlockCache] hole self-test on {} failed: {e}; wiping it: the block cache starts empty after every restart",
                root.display()
            );
            wipe_root(root, "the hole self-test failed")?;
            recreated = true;
            std::fs::create_dir_all(root)?;
            write_lineage(root, block_size, boot_id)?;
            false
        }
    };
    #[cfg(not(unix))]
    let hole_reporting = false;
    Ok(RootState {
        recreated,
        hole_reporting,
    })
}

/// Why the existing root cannot be reused; `None` when it can be. The boot
/// id is deliberately not compared: hole-map reconstruction already rejects
/// every block a crash could have damaged (see the module docs).
fn stale_reason(root: &Path, block_size: u64) -> Option<String> {
    match read_lineage(root) {
        None => Some("the lineage marker is missing or unreadable".to_string()),
        Some(lineage) if lineage.layout != LINEAGE_LAYOUT => Some(format!(
            "its layout {} is not {LINEAGE_LAYOUT}",
            lineage.layout
        )),
        Some(lineage) if lineage.block_size != block_size => Some(format!(
            "its block size {} is not {block_size}",
            lineage.block_size
        )),
        Some(_) => None,
    }
}

/// Rename `root` aside (it becomes `<parent>/<name>.stale-<unix_nanos>`,
/// removed on the blocking pool) and leave an empty root in its place.
fn wipe_root(root: &Path, reason: &str) -> std::io::Result<bool> {
    if !root.exists() {
        return Ok(false);
    }
    let name = root
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "blocks".to_string());
    let stale = root
        .parent()
        .map(|parent| parent.join(format!("{name}.stale-{}", unix_nanos())))
        .unwrap_or_else(|| PathBuf::from(format!("{name}.stale-{}", unix_nanos())));
    std::fs::rename(root, &stale)?;
    log::info!(
        "[BlockCache] wiped the block cache root ({reason}): {} renamed to {}",
        root.display(),
        stale.display()
    );
    tokio::task::spawn_blocking(move || {
        if let Err(e) = std::fs::remove_dir_all(&stale) {
            log::warn!(
                "[BlockCache] remove stale block cache root {}: {e}",
                stale.display()
            );
        }
    });
    Ok(true)
}

fn unix_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_nanos())
        .unwrap_or_default()
}

/// The root's recorded lineage: layout and block size. The marker's boot id
/// line is required by the format but its value is not used.
struct Lineage {
    layout: String,
    block_size: u64,
}

/// Parse the lineage marker; `None` when it is missing, torn or malformed -
/// anything this writer did not produce.
fn read_lineage(root: &Path) -> Option<Lineage> {
    let text = std::fs::read_to_string(root.join(LINEAGE_MARKER)).ok()?;
    let mut lines = text.lines();
    let layout = lines.next()?;
    let block_size = lines.next()?.strip_prefix("block_size=")?.parse().ok()?;
    let boot_id = lines.next()?.strip_prefix("boot_id=")?;
    if lines.next().is_some() || boot_id.is_empty() {
        return None;
    }
    Some(Lineage {
        layout: layout.to_string(),
        block_size,
    })
}

/// Write the lineage marker: a plain write, no fsync - a lost marker only
/// causes a wipe next boot, the safe direction.
fn write_lineage(root: &Path, block_size: u64, boot_id: Option<&str>) -> std::io::Result<()> {
    std::fs::write(
        root.join(LINEAGE_MARKER),
        format!(
            "{LINEAGE_LAYOUT}\nblock_size={block_size}\nboot_id={}\n",
            boot_id.unwrap_or(NO_BOOT_ID)
        ),
    )
}

/// Self-test that this root's filesystem keeps holes after writeback: write
/// the second half of a small sparse probe file, flush it, and require the
/// untouched first half to read as a hole and the written half as data. A
/// filesystem that reports everything as data, or that zero-fills small
/// holes when it writes the file back (APFS does for files up to at least
/// 8 MiB), would make [`present_blocks`] adopt blocks that were never
/// written. The probe is small and flushed because cached objects are often
/// small and are read back long after writeback; ext4 and XFS pass it.
/// The whole-file tier reuses it before trusting files left by a crash.
#[cfg(unix)]
pub(super) fn hole_probe(root: &Path) -> std::io::Result<bool> {
    const HALF: u64 = 64 * 1024;
    let path = root.join(".probe");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)?;
    let probe = (|| {
        use std::os::fd::AsRawFd;
        file.set_len(2 * HALF)?;
        pwrite_all(&file, &vec![0u8; HALF as usize], HALF)?;
        file.sync_data()?;
        let fd = file.as_raw_fd();
        Ok(lseek_whence(fd, 0, libc::SEEK_DATA)? == Some(HALF)
            && lseek_whence(fd, HALF, libc::SEEK_HOLE)? == Some(2 * HALF))
    })();
    std::fs::remove_file(&path)?;
    probe
}

/// `lseek(fd, offset, whence)`; `Ok(None)` for ENXIO (nothing left to find).
#[cfg(unix)]
pub(super) fn lseek_whence(
    fd: std::os::fd::RawFd,
    offset: u64,
    whence: libc::c_int,
) -> std::io::Result<Option<u64>> {
    let offset = libc::off_t::try_from(offset)
        .map_err(|_| std::io::Error::other("seek offset overflows off_t"))?;
    let position = unsafe { libc::lseek(fd, offset, whence) };
    if position >= 0 {
        return Ok(Some(u64::try_from(position).unwrap_or(u64::MAX)));
    }
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ENXIO) {
        Ok(None)
    } else {
        Err(error)
    }
}

/// `(object_size, present bits, present bytes)` of a cache file, found by
/// walking its data extents with `SEEK_DATA`/`SEEK_HOLE` from offset 0: a
/// block is present iff its whole byte range
/// `[b*bs, min((b+1)*bs, object_size))` is covered by data extents, so a
/// torn block (its unwritten tail is a hole) never is.
#[cfg(unix)]
fn present_blocks(file: &std::fs::File, block_size: u64) -> std::io::Result<(u64, Vec<u64>, u64)> {
    use std::os::fd::AsRawFd;
    let object_size = file.metadata()?.len();
    let blocks = block_count(object_size, block_size);
    let mut bits = vec![0u64; blocks.div_ceil(64) as usize];
    let mut present_bytes = 0u64;
    let fd = file.as_raw_fd();
    let mut offset = 0u64;
    while offset < object_size {
        // ENXIO: no data extent at or after `offset`, the rest is holes.
        let Some(data) = lseek_whence(fd, offset, libc::SEEK_DATA)? else {
            break;
        };
        let Some(hole) = lseek_whence(fd, data, libc::SEEK_HOLE)? else {
            break;
        };
        let end = hole.min(object_size);
        // the first block starting inside this extent; a block the extent
        // only partially covers (torn write) is skipped, not adopted
        let mut block = data.div_ceil(block_size);
        while block < blocks {
            let block_end = ((block + 1) * block_size).min(object_size);
            if block_end > end {
                break;
            }
            set_bit(&mut bits, block);
            present_bytes += block_end - block * block_size;
            block += 1;
        }
        offset = end.max(data + 1);
    }
    Ok((object_size, bits, present_bytes))
}

/// Bytes fetched from object storage for a block-aligned range plus the
/// object's total size, which a cold entry learns from its first fetch.
pub struct Fetched {
    pub bytes: Bytes,
    pub object_size: u64,
}

pub type FetchFuture = BoxFuture<'static, object_store::Result<Fetched>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Every block of the range was present.
    Hit,
    /// Some blocks were fetched.
    Partial,
    /// Every block was fetched (cold object or cold region).
    Miss,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Partial => "partial",
            Self::Miss => "miss",
        }
    }
}

#[derive(Debug)]
pub struct BlockRead {
    pub bytes: Bytes,
    pub object_size: u64,
    pub outcome: Outcome,
    /// Block-aligned bytes fetched from object storage for this request.
    pub remote_bytes: u64,
}

/// [`BlockRead`] for several ranges of one object; `bytes` is in request order.
#[derive(Debug)]
pub struct BlockReads {
    pub bytes: Vec<Bytes>,
    pub object_size: u64,
    pub outcome: Outcome,
    pub remote_bytes: u64,
}

/// Sort and merge overlapping or adjacent ranges.
fn merge_ranges(ranges: impl Iterator<Item = Range<u64>>) -> Vec<Range<u64>> {
    let mut sorted: Vec<Range<u64>> = ranges.collect();
    sorted.sort_by_key(|r| r.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(sorted.len());
    for range in sorted {
        match merged.last_mut() {
            Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
            _ => merged.push(range),
        }
    }
    merged
}

#[cfg(test)]
fn coalesce_block_runs(
    runs: Vec<Range<u64>>,
    block_size: u64,
    max_gap_bytes: Option<u64>,
) -> Vec<Range<u64>> {
    let gap_bytes = max_gap_bytes.unwrap_or(COALESCE_GAP_BYTES);
    let gap_blocks = gap_bytes.div_ceil(block_size);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(runs.len());
    for run in runs {
        match merged.last_mut() {
            Some(last) if run.start.saturating_sub(last.end) <= gap_blocks => last.end = run.end,
            _ => merged.push(run),
        }
    }
    merged
}

fn overlap(a: &Range<u64>, b: &Range<u64>) -> u64 {
    a.end.min(b.end).saturating_sub(a.start.max(b.start))
}

/// How one requested range is assembled; see [`plan_ranges`].
enum Plan {
    /// In hand without touching the cache file: an empty range, a range
    /// wholly inside one fill run (a zero-copy slice of the fetched bytes),
    /// or one spanning only fill runs (copied once into its own buffer).
    Ready(Bytes),
    /// Wholly inside present blocks: one `pread` of the range.
    Disk(Range<u64>),
    /// Touches present blocks and fill runs: one allocation of the range's
    /// length, filled piece by piece in offset order.
    Stitch {
        range: Range<u64>,
        pieces: Vec<Piece>,
    },
}

enum Piece {
    /// Already sliced to the piece out of the fetched run.
    Fill(Bytes),
    /// Present blocks, `pread` from the cache file.
    Disk(Range<u64>),
}

impl Plan {
    /// The whole range when the plan needs the cache file, `None` for
    /// [`Plan::Ready`]; the fallback re-fetches exactly these.
    fn unserved(&self) -> Option<&Range<u64>> {
        match self {
            Self::Ready(_) => None,
            Self::Disk(range) | Self::Stitch { range, .. } => Some(range),
        }
    }
}

/// Plan every requested range from the fetched fill runs and the blocks the
/// entry already has - never from a fill read back out of the file, which
/// is being written behind this read (if at all) and still has a hole where
/// the fill has not landed. Walking a range in offset order, each stretch
/// inside a run's byte span (`run.start*bs .. min(run.end*bs, object_size)`)
/// is a [`Piece::Fill`] sliced from the fetched bytes and each stretch
/// between runs is a [`Piece::Disk`] over present blocks (`missing_runs`
/// guarantees every wanted block is one or the other). One piece is a
/// [`Plan::Ready`] or [`Plan::Disk`]; several pieces that are all fills are
/// copied into one buffer now; a mix is a [`Plan::Stitch`] for the IO.
/// Plans line up with `requested`; empty ranges are `Ready(Bytes::new())`.
fn plan_ranges(
    requested: &[Range<u64>],
    fills: &[(Range<u64>, Bytes)],
    bs: u64,
    object_size: u64,
) -> Vec<Plan> {
    let mut runs: Vec<(Range<u64>, &Bytes)> = fills
        .iter()
        .map(|(run, bytes)| (run.start * bs..(run.end * bs).min(object_size), bytes))
        .collect();
    runs.sort_by_key(|(run, _)| run.start);
    // The next piece of a range starting at `pos`: `runs[*i]` is the first
    // run whose span ends after `pos` (fill runs are disjoint and sorted).
    let next_piece = |i: &mut usize, pos: &mut u64, end: u64| -> Piece {
        while runs.get(*i).is_some_and(|(run, _)| run.end <= *pos) {
            *i += 1;
        }
        match runs.get(*i) {
            Some((run, bytes)) if run.start <= *pos => {
                let piece_end = run.end.min(end);
                let piece = Piece::Fill(
                    bytes.slice((*pos - run.start) as usize..(piece_end - run.start) as usize),
                );
                if piece_end == run.end {
                    *i += 1;
                }
                *pos = piece_end;
                piece
            }
            next => {
                let piece_end = next.map_or(end, |(run, _)| run.start.min(end));
                let piece = Piece::Disk(*pos..piece_end);
                *pos = piece_end;
                piece
            }
        }
    };
    let mut plans = Vec::with_capacity(requested.len());
    for r in requested {
        if r.is_empty() {
            plans.push(Plan::Ready(Bytes::new()));
            continue;
        }
        let mut pos = r.start;
        let mut i = runs.partition_point(|(run, _)| run.end <= pos);
        let first = next_piece(&mut i, &mut pos, r.end);
        if pos == r.end {
            plans.push(match first {
                Piece::Fill(bytes) => Plan::Ready(bytes),
                Piece::Disk(range) => Plan::Disk(range),
            });
            continue;
        }
        let mut pieces = vec![first];
        while pos < r.end {
            pieces.push(next_piece(&mut i, &mut pos, r.end));
        }
        if pieces.iter().all(|piece| matches!(piece, Piece::Fill(_))) {
            let mut buf = Vec::with_capacity((r.end - r.start) as usize);
            for piece in pieces {
                if let Piece::Fill(bytes) = piece {
                    buf.extend_from_slice(&bytes);
                }
            }
            plans.push(Plan::Ready(Bytes::from(buf)));
        } else {
            plans.push(Plan::Stitch {
                range: r.clone(),
                pieces,
            });
        }
    }
    plans
}

/// Carry out `plans` against the cache file at `path`: `Ready` passes
/// through (a refcount bump), `Disk` is one `pread` into an exact-size
/// buffer, `Stitch` fills one allocation of the range's length piece by
/// piece. Any error (NotFound = evicted under us) fails the whole read;
/// the caller then re-fetches the unserved ranges.
fn read_plans(path: &Path, plans: &[Plan], direct_io: bool) -> std::io::Result<Vec<Bytes>> {
    let file = super::uring_io::open_cached(path, direct_io)?;
    let len_of = |range: &Range<u64>| {
        usize::try_from(range.end - range.start)
            .map_err(|_| std::io::Error::other("range exceeds address space"))
    };
    let mut disk_ranges = Vec::new();
    for plan in plans {
        match plan {
            Plan::Ready(_) => {}
            Plan::Disk(range) => disk_ranges.push(range.clone()),
            Plan::Stitch { pieces, .. } => {
                for piece in pieces {
                    if let Piece::Disk(range) = piece {
                        disk_ranges.push(range.clone());
                    }
                }
            }
        }
    }
    let disk_vec = match super::uring_io::read_ranges_batched(&file, &disk_ranges) {
        Ok(v) => v,
        Err(e) => {
            super::uring_io::invalidate_fd(path);
            return Err(e);
        }
    };
    let mut disk_bufs = disk_vec.into_iter();
    plans
        .iter()
        .map(|plan| match plan {
            Plan::Ready(bytes) => Ok(bytes.clone()),
            Plan::Disk(_) => Ok(
                disk_bufs.next().expect("batched disk buffer for Plan::Disk"),
            ),
            Plan::Stitch { range, pieces } => {
                let mut buf = Vec::with_capacity(len_of(range)?);
                for piece in pieces {
                    match piece {
                        Piece::Fill(bytes) => buf.extend_from_slice(bytes),
                        Piece::Disk(_) => {
                            let part = disk_bufs
                                .next()
                                .expect("batched disk buffer for Piece::Disk");
                            buf.extend_from_slice(&part);
                        }
                    }
                }
                Ok(Bytes::from(buf))
            }
        })
        .collect()
}

struct FillJob {
    entry: Arc<Entry>,
    writes: Vec<(Range<u64>, Bytes)>,
    /// Sum of the runs' lengths, the job's share of the queue budget.
    bytes: u64,
}

/// The write-behind queue: fills waiting for the [`FILL_WRITERS`], bounded
/// in bytes. Over budget a fill is dropped rather than making its read
/// wait; the blocks stay absent and a later reader fetches them again.
struct FillQueue {
    budget: u64,
    pending_bytes: AtomicU64,
    state: Mutex<FillQueueState>,
    ready: Condvar,
}

struct FillQueueState {
    jobs: VecDeque<FillJob>,
    closed: bool,
}

impl FillQueue {
    fn new(budget: u64) -> Arc<Self> {
        Arc::new(Self {
            budget,
            pending_bytes: AtomicU64::new(0),
            state: Mutex::new(FillQueueState {
                jobs: VecDeque::new(),
                closed: false,
            }),
            ready: Condvar::new(),
        })
    }

    /// Queue `job`, or drop it (counted) when its bytes would push the
    /// queue over budget. Never blocks.
    fn push(&self, job: FillJob) {
        let bytes = job.bytes;
        let admitted = self
            .pending_bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |pending| {
                (pending + bytes <= self.budget).then_some(pending + bytes)
            })
            .is_ok();
        if !admitted {
            metrics::QUERY_DISK_BLOCK_CACHE_FILLS_TOTAL
                .with_label_values(&["dropped"])
                .inc();
            metrics::QUERY_DISK_BLOCK_CACHE_FILL_BYTES_TOTAL
                .with_label_values(&["dropped"])
                .inc_by(bytes);
            return;
        }
        metrics::QUERY_DISK_BLOCK_CACHE_FILL_QUEUE_BYTES.add(bytes as i64);
        self.state.lock().jobs.push_back(job);
        self.ready.notify_one();
    }

    /// Block for the next job; `None` once the queue is closed.
    fn pop(&self) -> Option<FillJob> {
        let mut state = self.state.lock();
        loop {
            if state.closed {
                return None;
            }
            if let Some(job) = state.jobs.pop_front() {
                return Some(job);
            }
            self.ready.wait(&mut state);
        }
    }

    /// Release a finished job's bytes, whatever its outcome.
    fn finish(&self, bytes: u64) {
        self.pending_bytes.fetch_sub(bytes, Ordering::AcqRel);
        metrics::QUERY_DISK_BLOCK_CACHE_FILL_QUEUE_BYTES.sub(bytes as i64);
    }

    fn close(&self) {
        self.state.lock().closed = true;
        self.ready.notify_all();
    }
}

/// A fill writer: drains the queue until it is closed (the cache was
/// dropped). Each job upgrades the cache handle only for its own duration,
/// so a parked writer never keeps the cache alive.
fn fill_writer(queue: Arc<FillQueue>, cache: Weak<BlockCache>) {
    while let Some(job) = queue.pop() {
        let Some(cache) = cache.upgrade() else {
            return;
        };
        cache.write_fill(job);
    }
}

pub struct BlockCache {
    root: PathBuf,
    block_size: u64,
    touch_enabled: bool,
    direct_io: bool,
    buckets: Vec<Bucket>,
    fills: Arc<FillQueue>,
}

impl Drop for BlockCache {
    fn drop(&mut self) {
        // Release the writers' blocking-pool threads: a runtime shutdown
        // waits for blocking tasks forever.
        self.fills.close();
    }
}

struct Bucket {
    max_size: u64,
    release_size: u64,
    cur_size: AtomicU64,
    evicting: AtomicBool,
    index: RwLock<Index>,
    #[cfg(test)]
    touch_write_locks: AtomicU64,
    /// Keys whose cache file a deferred unlink ([`unlink_later`]) has yet to
    /// remove, with the number of such unlinks. The unlink removes the file
    /// by path, and every entry of a key uses the same path, so no entry is
    /// created or adopted for a key listed here: it would fill a file the
    /// unlink then deletes, and serve the recreated file's holes as zeros.
    /// Keys are added under the `index` write lock, in the critical section
    /// that takes their entry out; lock order is `index` then `unlinking`.
    unlinking: Arc<Mutex<HashMap<Arc<str>, usize>>>,
    /// Per-bucket single-flight map (`(entry_ptr, block_idx) -> InflightRun`)
    /// deduplicating concurrent cold misses with zero per-Entry memory overhead.
    /// `InflightLeader` retains `Arc<Entry>` until all its keys are removed,
    /// guaranteeing pointer identity cannot suffer ABA across eviction.
    inflight: Arc<Mutex<HashMap<(usize, u64), Arc<InflightRun>>>>,
}

impl Bucket {
    /// Record a pending unlink for each entry's file. Call with this bucket's
    /// index write-locked, in the critical section that removed the entries.
    fn pend_unlinks(&self, entries: &[Arc<Entry>]) {
        for entry in entries {
            self.pend_unlink(&entry.key);
        }
    }

    /// Record one pending unlink of `key`'s file. Call with this bucket's
    /// index write-locked.
    fn pend_unlink(&self, key: &Arc<str>) {
        *self.unlinking.lock().entry(Arc::clone(key)).or_insert(0) += 1;
    }

    /// Whether a deferred unlink of `key`'s file is still pending. Call with
    /// this bucket's index write-locked.
    fn unlink_pending(&self, key: &str) -> bool {
        self.unlinking.lock().contains_key(key)
    }
}

/// Release one pending unlink of `key` once its remove ran.
fn release_unlink(unlinking: &Mutex<HashMap<Arc<str>, usize>>, key: &str) {
    let mut pending = unlinking.lock();
    if let Some(count) = pending.get_mut(key) {
        *count -= 1;
        if *count == 0 {
            pending.remove(key);
        }
    }
}

/// One pending unlink of `key`, registered with [`Bucket::pend_unlink`] and
/// released when this is dropped: after the remove ran, or when the unlink
/// task panics or never runs (a shut-down runtime drops it unstarted). The
/// remove can then no longer run, so a new entry for the key is safe.
struct PendingUnlink {
    unlinking: Arc<Mutex<HashMap<Arc<str>, usize>>>,
    key: Arc<str>,
}

impl Drop for PendingUnlink {
    fn drop(&mut self) {
        release_unlink(&self.unlinking, &self.key);
    }
}

struct Index {
    entries: HashMap<Arc<str>, Arc<Entry>>,
    order: CacheStrategy,
}

pub struct Entry {
    key: Arc<str>,
    path: PathBuf,
    object_size: u64,
    block_size: u64,
    /// Monotonic nanoseconds, with zero reserved for an entry never promoted.
    last_touch: AtomicU64,
    /// Parsed once, not on the hit path; invalid dates use UNKNOWN_DATA_HOUR.
    data_hour: i64,
    state: Mutex<State>,
}

struct State {
    bits: Vec<u64>,
    present_bytes: u64,
    cold_readers: u32,
    evicted: bool,
    size_validated: bool,
}

struct ColdEntryGuard<'a> {
    cache: &'a BlockCache,
    entry: Arc<Entry>,
}

impl Drop for ColdEntryGuard<'_> {
    fn drop(&mut self) {
        let should_drop = {
            let mut st = self.entry.state.lock();
            st.cold_readers = st.cold_readers.saturating_sub(1);
            st.cold_readers == 0 && !st.size_validated && st.present_bytes == 0 && !st.evicted
        };
        if should_drop {
            self.cache.drop_entry(&self.entry);
        }
    }
}

struct InflightRun {
    run: Range<u64>,
    notify: tokio::sync::Notify,
    result: Mutex<Option<InflightResult>>,
}

#[derive(Clone)]
enum InflightResult {
    Ready { bytes: Bytes, object_size: u64 },
    Aborted,
}

struct InflightLeader {
    inflight: Arc<Mutex<HashMap<(usize, u64), Arc<InflightRun>>>>,
    _entry: Arc<Entry>,
    entry_id: usize,
    slot: Arc<InflightRun>,
    completed: bool,
}

impl InflightLeader {
    fn run(&self) -> Range<u64> {
        self.slot.run.clone()
    }

    fn finish(&mut self, outcome: InflightResult) {
        if self.completed {
            return;
        }
        self.completed = true;
        {
            let mut res = self.slot.result.lock();
            *res = Some(outcome);
        }
        {
            let mut map = self.inflight.lock();
            for b in self.slot.run.clone() {
                let k = (self.entry_id, b);
                if map.get(&k).is_some_and(|cur| Arc::ptr_eq(cur, &self.slot)) {
                    map.remove(&k);
                }
            }
        }
        self.slot.notify.notify_waiters();
    }

    fn complete(mut self, bytes: Bytes, object_size: u64) {
        self.finish(InflightResult::Ready { bytes, object_size });
    }

    fn abort(mut self) {
        self.finish(InflightResult::Aborted);
    }
}

impl Drop for InflightLeader {
    fn drop(&mut self) {
        if !self.completed {
            self.finish(InflightResult::Aborted);
        }
    }
}

async fn wait_inflight(slot: &InflightRun) -> InflightResult {
    loop {
        let notified = slot.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(res) = slot.result.lock().clone() {
            return res;
        }
        notified.await;
    }
}

/// A file found at startup and scanned for adoption, with the open handle
/// of the inode the scan read.
struct Adoption {
    key: Arc<str>,
    path: PathBuf,
    file: std::fs::File,
    object_size: u64,
    bits: Vec<u64>,
    present_bytes: u64,
}

impl Entry {
    fn new(key: Arc<str>, path: PathBuf, object_size: u64, block_size: u64) -> Self {
        let blocks = block_count(object_size, block_size);
        Self {
            data_hour: data_hour(&key),
            key,
            path,
            object_size,
            block_size,
            last_touch: AtomicU64::new(0),
            state: Mutex::new(State {
                bits: vec![0u64; blocks.div_ceil(64) as usize],
                present_bytes: 0,
                cold_readers: 0,
                evicted: false,
                size_validated: true,
            }),
        }
    }

    fn block_bytes(&self, block: u64) -> u64 {
        ((block + 1) * self.block_size).min(self.object_size) - block * self.block_size
    }

    /// Contiguous runs of absent blocks over the union of `block_ranges`,
    /// treating `covered` (a run whose bytes the caller already holds) as
    /// present. Runs closer than the coalescing gap merge into one span.
    #[cfg(test)]
    fn missing_runs(
        &self,
        block_ranges: &[Range<u64>],
        covered: &[(Range<u64>, Bytes)],
        max_gap_bytes: Option<u64>,
    ) -> Vec<Range<u64>> {
        let state = self.state.lock();
        let mut runs: Vec<Range<u64>> = Vec::new();
        for range in merge_ranges(block_ranges.iter().cloned()) {
            for block in range {
                if is_set(&state.bits, block)
                    || covered.iter().any(|(c, _)| c.contains(&block))
                {
                    continue;
                }
                match runs.last_mut() {
                    Some(last) if last.end == block => last.end += 1,
                    _ => runs.push(block..block + 1),
                }
            }
        }
        drop(state);
        coalesce_block_runs(runs, self.block_size, max_gap_bytes)
    }

    /// Partition missing blocks into `(leaders, waits)` under per-entry single-flight:
    /// blocks already being fetched by another task are returned in `waits`; unclaimed
    /// missing blocks are coalesced, registered in `self.inflight`, and returned as
    /// RAII [`InflightLeader`]s (auto-aborting on error or cancellation).
    fn claim_missing_runs(
        self: &Arc<Self>,
        bucket_inflight: &Arc<Mutex<HashMap<(usize, u64), Arc<InflightRun>>>>,
        block_ranges: &[Range<u64>],
        covered: &[(Range<u64>, Bytes)],
        max_gap_bytes: Option<u64>,
    ) -> (Vec<InflightLeader>, Vec<Arc<InflightRun>>) {
        let missing_blocks: Vec<u64> = {
            let state = self.state.lock();
            let mut out = Vec::new();
            for range in merge_ranges(block_ranges.iter().cloned()) {
                for block in range {
                    if !is_set(&state.bits, block)
                        && !covered.iter().any(|(c, _)| c.contains(&block))
                    {
                        out.push(block);
                    }
                }
            }
            out
        };
        if missing_blocks.is_empty() {
            return (Vec::new(), Vec::new());
        }

        let entry_id = Arc::as_ptr(self) as usize;
        let mut inflight = bucket_inflight.lock();
        let mut waits: Vec<Arc<InflightRun>> = Vec::new();
        let mut unclaimed: Vec<Range<u64>> = Vec::new();
        for block in missing_blocks {
            if let Some(existing) = inflight.get(&(entry_id, block)) {
                if !waits.iter().any(|w| Arc::ptr_eq(w, existing)) {
                    waits.push(Arc::clone(existing));
                }
            } else {
                match unclaimed.last_mut() {
                    Some(last) if last.end == block => last.end += 1,
                    _ => unclaimed.push(block..block + 1),
                }
            }
        }
        let gap_blocks = max_gap_bytes
            .unwrap_or(COALESCE_GAP_BYTES)
            .div_ceil(self.block_size);
        let mut coalesced: Vec<Range<u64>> = Vec::with_capacity(unclaimed.len());
        for run in unclaimed {
            let can_merge = coalesced.last().is_some_and(|last| {
                run.start.saturating_sub(last.end) <= gap_blocks
                    && (last.end..run.start).all(|b| {
                        !inflight.contains_key(&(entry_id, b))
                            && !covered.iter().any(|(c, _)| c.contains(&b))
                    })
            });
            if can_merge {
                coalesced.last_mut().unwrap().end = run.end;
            } else {
                coalesced.push(run);
            }
        }
        let mut leaders = Vec::with_capacity(coalesced.len());
        for run in coalesced {
            let slot = Arc::new(InflightRun {
                run: run.clone(),
                notify: tokio::sync::Notify::new(),
                result: Mutex::new(None),
            });
            for b in run {
                inflight
                    .entry((entry_id, b))
                    .or_insert_with(|| Arc::clone(&slot));
            }
            leaders.push(InflightLeader {
                inflight: Arc::clone(bucket_inflight),
                _entry: Arc::clone(self),
                entry_id,
                slot,
                completed: false,
            });
        }
        (leaders, waits)
    }

    /// Mark `blocks` present after their bytes were written; returns the
    /// newly accounted bytes (zero for already-present blocks or an evicted
    /// entry, whose file is gone or going).
    fn mark_present(&self, blocks: Range<u64>) -> u64 {
        let mut state = self.state.lock();
        if state.evicted {
            return 0;
        }
        let mut added = 0u64;
        for block in blocks {
            if !is_set(&state.bits, block) {
                set_bit(&mut state.bits, block);
                added += self.block_bytes(block);
            }
        }
        state.present_bytes += added;
        added
    }
}

/// Monotonic rather than wall time: clock corrections cannot postpone refreshes.
fn touch_clock() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    let elapsed = START.get_or_init(std::time::Instant::now).elapsed();
    // Saturate after centuries of uptime, never wrap to the zero sentinel.
    u64::try_from(elapsed.as_nanos())
        .unwrap_or(u64::MAX)
        .saturating_add(1)
}

/// Convert the existing strategy's YYYYMMDDHH key into a validated UTC hour.
fn data_hour(key: &str) -> i64 {
    super::get_file_time(key)
        .and_then(|hour| {
            chrono::NaiveDate::from_ymd_opt(
                i32::try_from(hour / 1_000_000).ok()?,
                ((hour / 10_000) % 100) as u32,
                ((hour / 100) % 100) as u32,
            )?
            .and_hms_opt((hour % 100) as u32, 0, 0)
            .map(|date| date.and_utc().timestamp())
        })
        .unwrap_or(UNKNOWN_DATA_HOUR)
}

/// Constant work per event. Future data hours count as age zero.
fn age_label(data_hour: i64, now: i64) -> &'static str {
    if data_hour == UNKNOWN_DATA_HOUR {
        return "unknown";
    }
    match now.saturating_sub(data_hour).max(0) {
        0..3600 => "lt1h",
        3600..21600 => "1h_6h",
        21600..86400 => "6h_24h",
        86400..259200 => "1d_3d",
        259200..604800 => "3d_7d",
        _ => "gt7d",
    }
}

fn record_age_bytes(event: &'static str, data_hour: i64, now: i64, bytes: u64) {
    if bytes > 0 {
        metrics::QUERY_DISK_BLOCK_CACHE_AGE_BYTES_TOTAL
            .with_label_values(&[event, age_label(data_hour, now)])
            .inc_by(bytes);
    }
}

fn block_count(object_size: u64, block_size: u64) -> u64 {
    object_size.div_ceil(block_size)
}

fn is_set(bits: &[u64], block: u64) -> bool {
    bits[(block / 64) as usize] & (1u64 << (block % 64)) != 0
}

fn set_bit(bits: &mut [u64], block: u64) {
    bits[(block / 64) as usize] |= 1u64 << (block % 64);
}

#[cfg(unix)]
fn pwrite_all(file: &std::fs::File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
}

#[cfg(windows)]
fn pwrite_all(file: &std::fs::File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let n = file.seek_write(&buf[done..], offset + done as u64)?;
        if n == 0 {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        done += n;
    }
    Ok(())
}

fn key_labels(key: &str) -> [&str; 2] {
    let mut parts = key.split('/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some("files"), Some(org), Some(stream_type)) => [org, stream_type],
        _ => ["unknown", "unknown"],
    }
}

fn generic(
    store: &'static str,
    error: impl std::error::Error + Send + Sync + 'static,
) -> object_store::Error {
    object_store::Error::Generic {
        store,
        source: Box::new(error),
    }
}

impl BlockCache {
    /// `max_size`/`release_size` are PER BUCKET, like the whole-file tier's
    /// config after its per-bucket split; `fill_queue_bytes` bounds the
    /// write-behind queue for the whole cache. Must run inside a Tokio
    /// runtime: the [`FILL_WRITERS`] are blocking-pool tasks that live as
    /// long as the cache.
    pub fn new(
        root: PathBuf,
        block_size: u64,
        max_size: u64,
        release_size: u64,
        strategy: &str,
        bucket_num: usize,
        fill_queue_bytes: u64,
    ) -> Arc<Self> {
        Self::new_with_direct_io(
            root,
            block_size,
            max_size,
            release_size,
            strategy,
            bucket_num,
            fill_queue_bytes,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_direct_io(
        root: PathBuf,
        block_size: u64,
        max_size: u64,
        release_size: u64,
        strategy: &str,
        bucket_num: usize,
        fill_queue_bytes: u64,
        direct_io: bool,
    ) -> Arc<Self> {
        assert!(block_size.is_power_of_two() && block_size >= 512);
        let buckets = (0..bucket_num.max(1))
            .map(|_| Bucket {
                max_size,
                release_size: release_size.max(block_size),
                cur_size: AtomicU64::new(0),
                evicting: AtomicBool::new(false),
                #[cfg(test)]
                touch_write_locks: AtomicU64::new(0),
                index: RwLock::new(Index {
                    entries: HashMap::new(),
                    order: CacheStrategy::new(strategy),
                }),
                unlinking: Arc::new(Mutex::new(HashMap::new())),
                inflight: Arc::new(Mutex::new(HashMap::new())),
            })
            .collect();
        let fills = FillQueue::new(fill_queue_bytes);
        let cache = Arc::new(Self {
            root,
            block_size,
            touch_enabled: !strategy.eq_ignore_ascii_case("fifo"),
            direct_io,
            buckets,
            fills: Arc::clone(&fills),
        });
        for _ in 0..FILL_WRITERS {
            let queue = Arc::clone(&fills);
            let cache = Arc::downgrade(&cache);
            tokio::task::spawn_blocking(move || fill_writer(queue, cache));
        }
        cache
    }

    pub fn block_size(&self) -> u64 {
        self.block_size
    }

    /// Bytes of fetched fills queued for or being written by the fill
    /// writers; zero once every queued fill landed, failed or was skipped.
    pub fn pending_fill_bytes(&self) -> u64 {
        self.fills.pending_bytes.load(Ordering::Acquire)
    }

    fn bucket(&self, key: &str) -> &Bucket {
        if self.buckets.len() == 1 {
            return &self.buckets[0];
        }
        let h = sum64_bytes(key.as_bytes());
        &self.buckets[(h % self.buckets.len() as u64) as usize]
    }

    fn path_for(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }

    /// `(max bytes, used bytes, entries)` summed over buckets.
    pub fn stats(&self) -> (u64, u64, usize) {
        let mut max = 0;
        let mut used = 0;
        let mut entries = 0;
        for bucket in &self.buckets {
            max += bucket.max_size;
            used += bucket.cur_size.load(Ordering::Relaxed);
            entries += bucket.index.read().entries.len();
        }
        (max, used, entries)
    }

    fn bucket_usage_bounds(&self) -> (u64, u64) {
        self.buckets
            .iter()
            .fold((u64::MAX, 0), |(min, max), bucket| {
                let used = bucket.cur_size.load(Ordering::Relaxed);
                (min.min(used), max.max(used))
            })
    }

    fn update_bucket_usage_metrics(&self) {
        let (min, max) = self.bucket_usage_bounds();
        // Prometheus integer gauges are signed; saturate instead of wrapping.
        metrics::QUERY_DISK_BLOCK_CACHE_BUCKET_USED_BYTES_MIN
            .set(i64::try_from(min).unwrap_or(i64::MAX));
        metrics::QUERY_DISK_BLOCK_CACHE_BUCKET_USED_BYTES_MAX
            .set(i64::try_from(max).unwrap_or(i64::MAX));
    }

    fn get_entry(&self, key: &str) -> Option<Arc<Entry>> {
        self.bucket(key).index.read().entries.get(key).cloned()
    }

    fn get_entry_with_guard(&self, key: &str) -> Option<(Arc<Entry>, Option<ColdEntryGuard<'_>>)> {
        let bucket = self.bucket(key);
        let index = bucket.index.read();
        let entry = Arc::clone(index.entries.get(key)?);
        let guard = {
            let mut st = entry.state.lock();
            if !st.size_validated && !st.evicted {
                st.cold_readers += 1;
                Some(ColdEntryGuard {
                    cache: self,
                    entry: Arc::clone(&entry),
                })
            } else {
                None
            }
        };
        Some((entry, guard))
    }

    /// The timestamp CAS is a reservation: only its winner takes the write
    /// lock. A throttled hit performs no index lookup or write-lock acquisition.
    /// `now` is injectable for deterministic interval and contention tests.
    fn touch_entry_at(&self, entry: &Arc<Entry>, now: u64) -> bool {
        if !self.touch_enabled {
            return false;
        }
        let now = now.max(1);
        let last = entry.last_touch.load(Ordering::Relaxed);
        if (last != 0 && now.saturating_sub(last) < TOUCH_INTERVAL_NANOS)
            || entry
                .last_touch
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
        {
            return false;
        }
        let bucket = self.bucket(&entry.key);
        #[cfg(test)]
        bucket.touch_write_locks.fetch_add(1, Ordering::Relaxed);
        let mut index = bucket.index.write();
        // An old Arc may outlive eviction and even a replacement for this key.
        // Never reinsert it, promote its successor or change byte accounting.
        if !index
            .entries
            .get(&*entry.key)
            .is_some_and(|current| Arc::ptr_eq(current, entry))
        {
            return false;
        }
        index.order.touch(&entry.key)
    }

    /// Insert an empty entry for a cold object, or adopt the one a concurrent
    /// cold reader inserted first. `None` while a deferred unlink of the
    /// key's previous file is pending (see [`Bucket::unlinking`]).
    fn insert_or_get(
        &self,
        key: &str,
        object_size: u64,
        size_validated: bool,
    ) -> Option<(Arc<Entry>, Option<ColdEntryGuard<'_>>)> {
        let bucket = self.bucket(key);
        let mut index = bucket.index.write();
        let mut retired_provisional: Option<Arc<Entry>> = None;
        if let Some(existing) = index.entries.get(key).cloned() {
            if existing.object_size != object_size {
                let existing_provisional = !existing.state.lock().size_validated;
                if size_validated && existing_provisional {
                    index.order.remove_key(&existing.key);
                    retired_provisional = index.entries.remove(&*existing.key);
                } else {
                    log::warn!(
                        "[BlockCache] object {key} size changed {} -> {object_size}; keeping the cached generation",
                        existing.object_size
                    );
                    let guard = {
                        let mut st = existing.state.lock();
                        if !st.size_validated && !st.evicted {
                            st.cold_readers += 1;
                            Some(ColdEntryGuard {
                                cache: self,
                                entry: Arc::clone(&existing),
                            })
                        } else {
                            None
                        }
                    };
                    return Some((existing, guard));
                }
            } else {
                let guard = {
                    let mut st = existing.state.lock();
                    if size_validated {
                        st.size_validated = true;
                    }
                    if !st.size_validated && !st.evicted {
                        st.cold_readers += 1;
                        Some(ColdEntryGuard {
                            cache: self,
                            entry: Arc::clone(&existing),
                        })
                    } else {
                        None
                    }
                };
                return Some((existing, guard));
            }
        }
        if let Some(stale) = retired_provisional {
            let released = self.retire(&stale);
            if released > 0 {
                bucket.cur_size.fetch_sub(released, Ordering::Relaxed);
                bucket.pend_unlinks(std::slice::from_ref(&stale));
                drop(index);
                unlink_later(bucket, vec![stale]);
                return None;
            }
        }
        if bucket.unlink_pending(key) {
            return None;
        }
        let key: Arc<str> = Arc::from(key);
        let entry = Arc::new(Entry::new(
            Arc::clone(&key),
            self.path_for(&key),
            object_size,
            self.block_size,
        ));
        let guard = if !size_validated {
            let mut st = entry.state.lock();
            st.size_validated = false;
            st.cold_readers = 1;
            Some(ColdEntryGuard {
                cache: self,
                entry: Arc::clone(&entry),
            })
        } else {
            None
        };
        index.order.insert(key.to_string(), 0);
        index.entries.insert(key, Arc::clone(&entry));
        let [org, stream_type] = key_labels(&entry.key);
        metrics::QUERY_DISK_BLOCK_CACHE_FILES
            .with_label_values(&[org, stream_type])
            .inc();
        Some((entry, guard))
    }

    /// Serve `requested` of object `key`: present blocks from the cache file,
    /// missing blocks through `fetch` (block-aligned ranges, clipped to the
    /// object once its size is known), the fetched runs queued for the fill
    /// writers behind the read. `requested.end` past the object end is
    /// clipped like `GetRange::as_range`; a start at or past it is
    /// `NotFound`. `owner` is held until the read returns (a remote fallback
    /// included) and through any blocking local read, but NOT by the
    /// write-behind fill queue (which enforces its own bounded byte budget).
    pub async fn read_through(
        &self,
        key: &str,
        requested: Range<u64>,
        owner: Option<Arc<dyn Send + Sync>>,
        fetch: &(dyn Fn(Range<u64>) -> FetchFuture + Sync),
    ) -> object_store::Result<BlockRead> {
        let mut reads = self
            .read_through_many(key, std::slice::from_ref(&requested), owner, fetch)
            .await?;
        Ok(BlockRead {
            bytes: reads.bytes.pop().unwrap_or_default(),
            object_size: reads.object_size,
            outcome: reads.outcome,
            remote_bytes: reads.remote_bytes,
        })
    }

    /// [`Self::read_through`] for several ranges of one object at once: the
    /// missing blocks of all ranges are fetched together (a block shared by
    /// two ranges is fetched once), then every range is assembled from the
    /// fetched runs and the cache file's present blocks ([`plan_ranges`]).
    /// Results are in request order.
    pub async fn read_through_many(
        &self,
        key: &str,
        requested: &[Range<u64>],
        owner: Option<Arc<dyn Send + Sync>>,
        fetch: &(dyn Fn(Range<u64>) -> FetchFuture + Sync),
    ) -> object_store::Result<BlockReads> {
        self.read_through_many_sized(key, requested, None, None, owner, fetch)
            .await
    }

    /// Like [`Self::read_through_many`], but when the caller already knows the
    /// object's exact byte size (e.g. a `.bf` whose footer was just parsed),
    /// a cold cache entry skips the serial first-block size probe and fetches
    /// all missing blocks in one parallel wave.
    ///
    /// `max_coalesce_gap_bytes` optionally overrides the global 1 MiB coalesce
    /// gap (e.g. sparse `.bf` row reads inside a 26 MiB composite section pass
    /// a small gap so 50 random rows do not bridge 500 KiB holes into a 26 MiB
    /// whole-section download).
    pub async fn read_through_many_sized(
        &self,
        key: &str,
        requested: &[Range<u64>],
        known_object_size: Option<u64>,
        max_coalesce_gap_bytes: Option<u64>,
        owner: Option<Arc<dyn Send + Sync>>,
        fetch: &(dyn Fn(Range<u64>) -> FetchFuture + Sync),
    ) -> object_store::Result<BlockReads> {
        if requested.iter().any(|r| r.start > r.end) {
            return Err(crate::storage::Error::BadRange(key.to_string()).into());
        }
        if requested.is_empty() {
            return Ok(BlockReads {
                bytes: Vec::new(),
                object_size: 0,
                outcome: Outcome::Hit,
                remote_bytes: 0,
            });
        }
        // The cold fetch covers the lowest non-empty range; with only empty
        // ranges it reads block 0 (a zero-length GET is not a valid request).
        let first = requested
            .iter()
            .filter(|r| !r.is_empty())
            .min_by_key(|r| r.start)
            .cloned()
            .unwrap_or(0..1);
        let bs = self.block_size;
        let mut fills: Vec<(Range<u64>, Bytes)> = Vec::new();
        let mut remote_bytes = 0u64;
        let (entry, _cold_guard) = match self.get_entry_with_guard(key) {
            Some(pair) => pair,
            None if known_object_size.is_some_and(|sz| sz > 0) => {
                let known_size = known_object_size.unwrap();
                let ranges = clip_ranges(key, requested, known_size)?;
                let wanted = merge_ranges(ranges.iter().filter(|r| !r.is_empty()).cloned());
                if wanted.is_empty() {
                    return Ok(BlockReads {
                        bytes: vec![Bytes::new(); requested.len()],
                        object_size: known_size,
                        outcome: Outcome::Hit,
                        remote_bytes: 0,
                    });
                }
                match self.insert_or_get(key, known_size, false) {
                    Some(pair) => pair,
                    None => {
                        log::debug!(
                            "[BlockCache] {key} unlink pending, serving remote without caching"
                        );
                        let plans = plan_ranges(&ranges, &fills, bs, known_size);
                        return serve_remote(key, plans, known_size, remote_bytes, fetch).await;
                    }
                }
            }
            None => {
                // Cold object: the first fetch also tells us its size. Past the
                // end the store clips the response (`as_range` semantics).
                let run = first.start / bs..first.end.div_ceil(bs);
                let fetched = fetch(run.start * bs..run.end * bs).await?;
                let object_size = fetched.object_size;
                let run = run.start..run.end.min(block_count(object_size, bs));
                let expected = (run.end * bs)
                    .min(object_size)
                    .saturating_sub(run.start * bs);
                if fetched.bytes.len() as u64 != expected {
                    return Err(short_response(key, expected, fetched.bytes.len()));
                }
                remote_bytes += expected;
                fills.push((run, fetched.bytes));
                match self.insert_or_get(key, object_size, true) {
                    Some(pair) => pair,
                    None => {
                        // The previous file of this key is still being
                        // unlinked: serve without caching.
                        log::debug!(
                            "[BlockCache] {key} unlink pending, serving remote without caching"
                        );
                        let ranges = clip_ranges(key, requested, object_size)?;
                        let plans = plan_ranges(&ranges, &fills, bs, object_size);
                        return serve_remote(key, plans, object_size, remote_bytes, fetch).await;
                    }
                }
            }
        };
        let object_size = entry.object_size;
        let ranges = match clip_ranges(key, requested, object_size) {
            Ok(ranges) => ranges,
            Err(err) => {
                if !entry.state.lock().size_validated {
                    let run = first.start / bs..first.end.div_ceil(bs);
                    let fetched = fetch(run.start * bs..run.end * bs).await?;
                    if fetched.object_size != object_size {
                        log::warn!(
                            "[BlockCache] {key} provisional object_size={object_size} disagreed with remote {}; retrying unsized",
                            fetched.object_size
                        );
                        self.drop_entry(&entry);
                        drop(_cold_guard);
                        return Box::pin(self.read_through_many(key, requested, owner, fetch))
                            .await;
                    }
                    entry.state.lock().size_validated = true;
                }
                return Err(err);
            }
        };
        let wanted = merge_ranges(ranges.iter().filter(|r| !r.is_empty()).cloned());
        let wanted_blocks: Vec<Range<u64>> = wanted
            .iter()
            .map(|r| r.start / bs..r.end.div_ceil(bs))
            .collect();
        let mut in_hand: Vec<(Range<u64>, Bytes)> = fills.clone();
        let bucket_inflight = Arc::clone(&self.bucket(key).inflight);
        loop {
            let (leaders, waits) = entry.claim_missing_runs(
                &bucket_inflight,
                &wanted_blocks,
                &in_hand,
                max_coalesce_gap_bytes,
            );
            if leaders.is_empty() && waits.is_empty() {
                break;
            }

            // Eagerly construct leader fetch futures so `&entry`/`&fetch` do not
            // make the returned future non-Send/non-spawnable.
            let leader_futs: Vec<_> = leaders
                .into_iter()
                .map(|leader| {
                    let run = leader.run();
                    let byte_range = run.start * bs..(run.end * bs).min(object_size);
                    let fut = fetch(byte_range);
                    async move {
                        match fut.await {
                            Ok(fetched) => {
                                if fetched.object_size != object_size {
                                    leader.abort();
                                    return Ok((run, None, true));
                                }
                                let expected = (run.end * bs).min(object_size) - run.start * bs;
                                if fetched.bytes.len() as u64 != expected {
                                    leader.abort();
                                    return Err(short_response(key, expected, fetched.bytes.len()));
                                }
                                let bytes = fetched.bytes;
                                leader.complete(bytes.clone(), fetched.object_size);
                                Ok((run, Some((bytes, expected)), false))
                            }
                            Err(e) => {
                                leader.abort();
                                Err(e)
                            }
                        }
                    }
                })
                .collect();

            let wait_fut = async {
                let mut waited_ready: Vec<(Range<u64>, Bytes, u64)> = Vec::new();
                let mut any_aborted = false;
                let wait_results =
                    futures::future::join_all(waits.iter().map(|s| wait_inflight(s))).await;
                for (slot, res) in waits.into_iter().zip(wait_results) {
                    match res {
                        InflightResult::Ready {
                            bytes,
                            object_size: rem_sz,
                        } => {
                            waited_ready.push((slot.run.clone(), bytes, rem_sz));
                        }
                        InflightResult::Aborted => {
                            any_aborted = true;
                        }
                    }
                }
                (waited_ready, any_aborted)
            };

            let leader_fut = futures::stream::iter(leader_futs)
                .buffer_unordered(FILL_CONCURRENCY)
                .try_collect::<Vec<_>>();

            let (leader_items, (waited_ready, any_aborted)) = futures::future::try_join(
                leader_fut,
                async { Ok::<_, object_store::Error>(wait_fut.await) },
            )
            .await?;

            let mut size_mismatch = false;
            for (run, data_opt, mismatch) in leader_items {
                if mismatch {
                    size_mismatch = true;
                    break;
                }
                if let Some((bytes, expected)) = data_opt {
                    entry.state.lock().size_validated = true;
                    remote_bytes += expected;
                    fills.push((run.clone(), bytes.clone()));
                    in_hand.push((run, bytes));
                }
            }
            if !size_mismatch {
                for (run, bytes, rem_sz) in waited_ready {
                    if rem_sz != object_size {
                        size_mismatch = true;
                        break;
                    }
                    entry.state.lock().size_validated = true;
                    in_hand.push((run, bytes));
                }
            }
            if size_mismatch {
                log::warn!(
                    "[BlockCache] {key} object_size={object_size} disagreed with remote; retrying unsized"
                );
                self.drop_entry(&entry);
                drop(_cold_guard);
                return Box::pin(self.read_through_many(key, requested, owner, fetch)).await;
            }
            if !any_aborted {
                break;
            }
        }
        let wanted_block_count: u64 = merge_ranges(wanted_blocks.iter().cloned())
            .iter()
            .map(|r| r.end - r.start)
            .sum();
        let filled_blocks: u64 = fills
            .iter()
            .flat_map(|(run, _)| wanted_blocks.iter().map(move |w| overlap(run, w)))
            .sum();
        let outcome = if fills.is_empty() {
            Outcome::Hit
        } else if filled_blocks >= wanted_block_count {
            Outcome::Miss
        } else {
            Outcome::Partial
        };
        let wanted_bytes: u64 = wanted.iter().map(|r| r.end - r.start).sum();
        // Logical bytes of the request that fills (not present blocks) supplied.
        let miss_logical: u64 = fills
            .iter()
            .flat_map(|(run, _)| {
                let run_bytes = run.start * bs..(run.end * bs).min(object_size);
                wanted.iter().map(move |w| overlap(&run_bytes, w))
            })
            .sum();
        let hit_bytes = wanted_bytes.saturating_sub(miss_logical);
        // Promote before handing fills to writers: a partial read's own fill
        // may exceed capacity and trigger eviction of the entry being read.
        if hit_bytes > 0 && self.touch_enabled {
            self.touch_entry_at(&entry, touch_clock());
        }
        // Every range is assembled from what is in hand - the fetched runs
        // and the file's present blocks - never from a fill read back out of
        // the file: the fills are written behind this read (if at all), so
        // the file still has a hole where one has not landed.
        let plans = plan_ranges(&ranges, &in_hand, bs, object_size);
        // Hand the fetched runs to the fill writers before the local read so
        // the write overlaps it. Over the queue budget the job is dropped:
        // the blocks stay absent and a later reader fetches them again.
        let fill_bytes: u64 = fills.iter().map(|(_, bytes)| bytes.len() as u64).sum();
        if fill_bytes > 0 {
            self.fills.push(FillJob {
                entry: Arc::clone(&entry),
                writes: fills,
                bytes: fill_bytes,
            });
        }
        let bytes = if plans.iter().any(|plan| plan.unserved().is_some()) {
            let reader = Arc::clone(&entry);
            let direct_io = self.direct_io;
            // The read holds its own clone, so a read that started keeps the
            // owner until it returns even if this future is dropped; one
            // dropped while still queued releases it at once. `owner` itself
            // stays held through a remote fallback.
            let (read, plans, evicted) =
                crate::runtime::spawn_blocking_owned(owner.clone(), move || {
                    let read = read_plans(&reader.path, &plans, direct_io);
                    // Checked after the read: the path names this entry's file
                    // only until its eviction schedules the unlink. Once the
                    // unlink ran, a successor may have recreated the file, with
                    // holes where this entry's present blocks were.
                    let evicted = reader.state.lock().evicted;
                    (read, plans, evicted)
                })
                .await
                .map_err(|e| generic("disk block cache", e))?;
            match read {
                Ok(_) if evicted => {
                    log::debug!("[BlockCache] {key} evicted during read, serving remote");
                    return serve_remote(key, plans, object_size, remote_bytes, fetch).await;
                }
                Ok(bytes) => bytes,
                Err(error) => {
                    // Evicted between lookup and IO (NotFound), or the local
                    // disk misbehaved: a cache must never fail the query.
                    // Drop the entry so the next reader starts cold (a queued
                    // fill for it is skipped), serve this one from object
                    // storage without caching it. Ranges already in hand keep
                    // their bytes — only the plans that needed the file are
                    // re-fetched, in request order.
                    if error.kind() == std::io::ErrorKind::NotFound {
                        log::debug!("[BlockCache] {key} evicted during read, serving remote");
                    } else {
                        log::warn!("[BlockCache] {key} local IO failed, serving remote: {error}");
                    }
                    self.drop_entry(&entry);
                    return serve_remote(key, plans, object_size, remote_bytes, fetch).await;
                }
            }
        } else {
            plans
                .into_iter()
                .map(|plan| match plan {
                    Plan::Ready(bytes) => bytes,
                    Plan::Disk(_) | Plan::Stitch { .. } => unreachable!("no plan needs the file"),
                })
                .collect()
        };
        let now = chrono::Utc::now().timestamp();
        record_age_bytes("hit", entry.data_hour, now, hit_bytes);
        record_age_bytes("fill", entry.data_hour, now, remote_bytes);
        metrics::QUERY_DISK_BLOCK_CACHE_REQUESTS_TOTAL
            .with_label_values(&[outcome.as_str()])
            .inc();
        metrics::QUERY_DISK_BLOCK_CACHE_BYTES_TOTAL
            .with_label_values(&["block"])
            .inc_by(hit_bytes);
        metrics::QUERY_DISK_BLOCK_CACHE_BYTES_TOTAL
            .with_label_values(&["remote"])
            .inc_by(remote_bytes);
        Ok(BlockReads {
            bytes,
            object_size,
            outcome,
            remote_bytes,
        })
    }

    /// Whether a request of `total_bytes` belongs in this tier: one request
    /// must not displace half a bucket.
    pub fn admits(&self, total_bytes: u64) -> bool {
        total_bytes <= self.buckets[0].max_size / 2
    }

    /// Size of an object this tier already knows, for callers that hold a
    /// relative (`Suffix`/`Offset`) range.
    pub fn object_size(&self, key: &str) -> Option<u64> {
        self.get_entry(key)
            .filter(|entry| entry.state.lock().size_validated)
            .map(|entry| entry.object_size)
    }

    /// Drop the entry for `key` (e.g. the whole file was cached and the blocks
    /// are redundant). The unlink runs on the blocking pool.
    pub fn remove(&self, key: &str) {
        let bucket = self.bucket(key);
        let entry = {
            let mut index = bucket.index.write();
            index.order.remove_key(key);
            let entry = index.entries.remove(key);
            if let Some(entry) = &entry {
                bucket.pend_unlinks(std::slice::from_ref(entry));
            }
            entry
        };
        if let Some(entry) = entry {
            let released = self.retire(&entry);
            bucket.cur_size.fetch_sub(released, Ordering::Relaxed);
            unlink_later(bucket, vec![entry]);
        }
    }

    /// Drop `entry` only if it is still the indexed generation of its key:
    /// a newer entry inserted after an eviction must survive.
    fn drop_entry(&self, entry: &Arc<Entry>) {
        let bucket = self.bucket(&entry.key);
        let (removed, needs_unlink) = {
            let mut index = bucket.index.write();
            match index.entries.get(&*entry.key) {
                Some(current) if Arc::ptr_eq(current, entry) => {
                    let needs_unlink = {
                        let mut st = entry.state.lock();
                        let needs = st.size_validated || st.present_bytes > 0;
                        if !needs {
                            st.evicted = true;
                        }
                        needs
                    };
                    index.order.remove_key(&entry.key);
                    if needs_unlink {
                        bucket.pend_unlinks(std::slice::from_ref(entry));
                    }
                    (index.entries.remove(&*entry.key), needs_unlink)
                }
                _ => (None, false),
            }
        };
        if let Some(entry) = removed {
            let released = self.retire(&entry);
            bucket.cur_size.fetch_sub(released, Ordering::Relaxed);
            if needs_unlink {
                unlink_later(bucket, vec![entry]);
            }
        }
    }

    /// Mark an entry evicted (no further accounting) and return its bytes;
    /// must run after it left the index.
    fn retire(&self, entry: &Entry) -> u64 {
        let released = {
            let mut state = entry.state.lock();
            state.evicted = true;
            let released = state.present_bytes;
            state.bits.fill(0);
            state.present_bytes = 0;
            released
        };
        let [org, stream_type] = key_labels(&entry.key);
        metrics::QUERY_DISK_BLOCK_CACHE_FILES
            .with_label_values(&[org, stream_type])
            .dec();
        metrics::QUERY_DISK_BLOCK_CACHE_USED_BYTES
            .with_label_values(&[org, stream_type])
            .sub(released as i64);
        released
    }

    /// Evict in strategy order until `need` bytes are released. One sweeper
    /// per bucket at a time; index entries leave under the write lock, files
    /// are unlinked afterwards off the lock.
    fn evict(&self, bucket: &Bucket, need: u64) {
        if bucket
            .evicting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let need = need
            .max(
                bucket
                    .cur_size
                    .load(Ordering::Relaxed)
                    .saturating_sub(bucket.max_size),
            )
            .max(self.block_size);
        let start = std::time::Instant::now();
        let mut victims = Vec::new();
        let mut released = 0u64;
        let now = chrono::Utc::now().timestamp();
        {
            let mut index = bucket.index.write();
            while released < need {
                let Some((key, _)) = index.order.remove() else {
                    break;
                };
                if let Some(entry) = index.entries.remove(key.as_str()) {
                    let bytes = self.retire(&entry);
                    record_age_bytes("evict", entry.data_hour, now, bytes);
                    released += bytes;
                    victims.push(entry);
                }
            }
            bucket.pend_unlinks(&victims);
        }
        bucket.cur_size.fetch_sub(released, Ordering::Relaxed);
        metrics::QUERY_DISK_BLOCK_CACHE_EVICTION_BATCHES_TOTAL.inc();
        metrics::QUERY_DISK_BLOCK_CACHE_EVICTION_BYTES_TOTAL.inc_by(released);
        bucket.evicting.store(false, Ordering::Release);
        log::info!(
            "[BlockCache] evicted {} entries, released {released} bytes, took {} ms",
            victims.len(),
            start.elapsed().as_millis()
        );
        unlink_later(bucket, victims);
    }

    /// Rebuild the index from the cache directory: each file's present
    /// blocks are reconstructed from the filesystem's data extents
    /// ([`present_blocks`]); files with nothing present (empty object, no
    /// data, unreadable) are removed - unless a live entry already owns the
    /// path. Off unix nothing is adopted: the whole tier is unix-only.
    pub async fn load(self: &Arc<Self>) -> Result<usize, anyhow::Error> {
        let cache = Arc::clone(self);
        tokio::task::spawn_blocking(move || cache.load_blocking()).await?
    }

    fn load_blocking(&self) -> Result<usize, anyhow::Error> {
        let mut loaded = 0usize;
        let mut stack = vec![self.root.clone()];
        while let Some(dir) = stack.pop() {
            let entries = match std::fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            for dir_entry in entries {
                let dir_entry = dir_entry?;
                let path = dir_entry.path();
                if dir_entry.file_type()?.is_dir() {
                    stack.push(path);
                    continue;
                }
                let Some(key) = path
                    .strip_prefix(&self.root)
                    .ok()
                    .and_then(|p| p.to_str())
                    .map(|k| k.replace('\\', "/"))
                else {
                    continue;
                };
                if key.split('/').all(|part| !part.starts_with('.')) {
                    // Skip the root's own lineage marker and self-test
                    // probe: a cache key never has a dotfile component.
                    if self.adopt_file(&key, &path) {
                        loaded += 1;
                    }
                }
            }
        }
        Ok(loaded)
    }

    /// Index one file found at startup; returns whether it became an entry.
    fn adopt_file(&self, key: &str, path: &Path) -> bool {
        self.scan_adoption(key, path)
            .is_some_and(|adoption| self.publish_adoption(adoption))
    }

    /// Reconstruct the present blocks of a file found at startup, off the
    /// index lock. `None` when a live entry owns the key or the file is not
    /// adoptable (then it is removed).
    fn scan_adoption(&self, key: &str, path: &Path) -> Option<Adoption> {
        let bucket = self.bucket(key);
        if bucket.index.read().entries.contains_key(key) {
            return None;
        }
        // Not ours, torn (a hole where a block was half written), written
        // with another block size, or unreadable: remove it.
        let scanned = std::fs::File::open(path).ok().and_then(|file| {
            #[cfg(unix)]
            {
                let blocks = present_blocks(&file, self.block_size).ok()?;
                Some((file, blocks))
            }
            #[cfg(not(unix))]
            {
                let _ = &file;
                None
            }
        });
        let Some((file, (object_size, bits, present_bytes))) = scanned else {
            remove_unowned(bucket, key, path, "invalid");
            return None;
        };
        if object_size == 0 || present_bytes == 0 {
            remove_unowned(bucket, key, path, "empty");
            return None;
        }
        Some(Adoption {
            key: Arc::from(key),
            path: path.to_path_buf(),
            file,
            object_size,
            bits,
            present_bytes,
        })
    }

    /// Publish a scanned file as an entry; returns whether it became one.
    /// The scan read the inode it opened, while the path may have moved on:
    /// an eviction of an entry created meanwhile, or a late fill's orphan
    /// cleanup, can unlink it and finish before this runs, leaving no pending
    /// unlink behind. Every unlink of a cache path is registered under the
    /// index write lock before it runs, and nothing else links or renames
    /// files in the root, so with the lock held, no pending unlink and the
    /// opened inode still linked mean the path still names the scanned file.
    fn publish_adoption(&self, adoption: Adoption) -> bool {
        let Adoption {
            key,
            path,
            file,
            object_size,
            bits,
            present_bytes,
        } = adoption;
        let bucket = self.bucket(&key);
        let entry = Arc::new(Entry {
            key: Arc::clone(&key),
            path,
            object_size,
            block_size: self.block_size,
            last_touch: AtomicU64::new(0),
            data_hour: data_hour(&key),
            state: Mutex::new(State {
                bits,
                present_bytes,
                cold_readers: 0,
                evicted: false,
                size_validated: true,
            }),
        });
        let mut index = bucket.index.write();
        if index.entries.contains_key(&*key) || bucket.unlink_pending(&key) || !still_linked(&file)
        {
            return false;
        }
        index.order.insert(key.to_string(), 0);
        index.entries.insert(Arc::clone(&key), entry);
        drop(index);
        drop(file);
        bucket.cur_size.fetch_add(present_bytes, Ordering::Relaxed);
        let [org, stream_type] = key_labels(&key);
        metrics::QUERY_DISK_BLOCK_CACHE_FILES
            .with_label_values(&[org, stream_type])
            .inc();
        metrics::QUERY_DISK_BLOCK_CACHE_USED_BYTES
            .with_label_values(&[org, stream_type])
            .add(present_bytes as i64);
        true
    }

    /// Run one queued fill on a writer thread: `pwrite` its runs into the
    /// cache file, then make the blocks servable. Skipped outright when the
    /// entry was evicted meanwhile (its file is gone or going). A write
    /// error drops the entry so the next reader starts cold; no retry.
    fn write_fill(&self, job: FillJob) {
        let FillJob {
            entry,
            writes,
            bytes,
        } = job;
        let outcome = if entry.state.lock().evicted {
            "skipped"
        } else if let Err(error) = write_runs(&entry, &writes, self.direct_io) {
            log::warn!(
                "[BlockCache] {} fill write failed, dropping the entry: {error}",
                entry.key
            );
            self.drop_entry(&entry);
            "failed"
        } else {
            if entry.state.lock().evicted {
                // Evicted while the fill was in flight: the sweeper's unlink
                // may have preceded our create, leaving an orphan file. Remove
                // it only while no newer entry owns the path; the pending
                // unlink then keeps new entries out until the file is gone.
                let bucket = self.bucket(&entry.key);
                let orphan = {
                    let index = bucket.index.write();
                    let orphan = !index.entries.contains_key(&*entry.key);
                    if orphan {
                        bucket.pend_unlinks(std::slice::from_ref(&entry));
                    }
                    orphan
                };
                if orphan {
                    unlink_later(bucket, vec![Arc::clone(&entry)]);
                }
            }
            let added: u64 = writes
                .iter()
                .map(|(run, _)| entry.mark_present(run.clone()))
                .sum();
            if added > 0 {
                let bucket = self.bucket(&entry.key);
                let cur = bucket.cur_size.fetch_add(added, Ordering::Relaxed) + added;
                let [org, stream_type] = key_labels(&entry.key);
                metrics::QUERY_DISK_BLOCK_CACHE_USED_BYTES
                    .with_label_values(&[org, stream_type])
                    .add(added as i64);
                if cur > bucket.max_size {
                    self.evict(bucket, bucket.release_size.max(added));
                }
            }
            "written"
        };
        metrics::QUERY_DISK_BLOCK_CACHE_FILLS_TOTAL
            .with_label_values(&[outcome])
            .inc();
        metrics::QUERY_DISK_BLOCK_CACHE_FILL_BYTES_TOTAL
            .with_label_values(&[outcome])
            .inc_by(bytes);
        // Last: a zero `pending_fill_bytes` means every queued fill is fully
        // accounted (and any orphan unlink is already scheduled).
        self.fills.finish(bytes);
    }
}

fn short_response(key: &str, expected: u64, got: usize) -> object_store::Error {
    generic(
        "disk block cache",
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{key}: range response of {got} bytes, expected {expected}"),
        ),
    )
}

/// Clip `requested` to the object like `GetRange::as_range`; a start at or
/// past the end of a non-empty range is `NotFound`.
fn clip_ranges(
    key: &str,
    requested: &[Range<u64>],
    object_size: u64,
) -> object_store::Result<Vec<Range<u64>>> {
    let mut ranges = Vec::with_capacity(requested.len());
    for r in requested {
        if r.start > object_size || (r.start == object_size && !r.is_empty()) {
            return Err(object_store::Error::NotFound {
                path: key.to_string(),
                source: Box::new(std::io::Error::other(format!(
                    "range start {} beyond object size {object_size}",
                    r.start
                ))),
            });
        }
        ranges.push(r.start..r.end.min(object_size));
    }
    Ok(ranges)
}

/// Serve `plans` without the cache file: ranges already in hand keep their
/// bytes, every range that needed the file is fetched as is, in request
/// order. `remote_bytes` counts what was fetched before. A miss.
async fn serve_remote(
    key: &str,
    plans: Vec<Plan>,
    object_size: u64,
    mut remote_bytes: u64,
    fetch: &(dyn Fn(Range<u64>) -> FetchFuture + Sync),
) -> object_store::Result<BlockReads> {
    // Zero-length ranges are always `Ready`, so every fetch here is a valid
    // request.
    let fetches: Vec<FetchFuture> = plans
        .iter()
        .filter_map(|plan| plan.unserved().map(|range| fetch(range.clone())))
        .collect();
    let mut results = futures::stream::iter(fetches)
        .buffered(FILL_CONCURRENCY)
        .try_collect::<Vec<Fetched>>()
        .await?
        .into_iter();
    let mut bytes = Vec::with_capacity(plans.len());
    for plan in plans {
        let range = match plan {
            Plan::Ready(ready) => {
                bytes.push(ready);
                continue;
            }
            Plan::Disk(range) | Plan::Stitch { range, .. } => range,
        };
        let want = range.end - range.start;
        let fetched = results.next().ok_or_else(|| short_response(key, want, 0))?;
        let len = fetched.bytes.len() as u64;
        if len != want {
            return Err(short_response(key, want, len as usize));
        }
        remote_bytes += len;
        bytes.push(fetched.bytes);
    }
    metrics::QUERY_DISK_BLOCK_CACHE_REQUESTS_TOTAL
        .with_label_values(&["miss"])
        .inc();
    metrics::QUERY_DISK_BLOCK_CACHE_BYTES_TOTAL
        .with_label_values(&["remote"])
        .inc_by(remote_bytes);
    record_age_bytes(
        "fill",
        data_hour(key),
        chrono::Utc::now().timestamp(),
        remote_bytes,
    );
    Ok(BlockReads {
        bytes,
        object_size,
        outcome: Outcome::Miss,
        remote_bytes,
    })
}

/// Write `writes` (block runs, bytes) into `entry`'s cache file, creating
/// it if needed: the file mirrors the object exactly, its logical length is
/// the object's size, so every never-fetched offset is a hole - which is
/// what [`present_blocks`] reads back. The file may also be gone (unlinked
/// by an eviction sweep that raced the lookup); it is recreated and the
/// caller's orphan check cleans up.
fn write_runs(
    entry: &Entry,
    writes: &[(Range<u64>, Bytes)],
    direct_io: bool,
) -> std::io::Result<()> {
    if let Some(parent) = entry.path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    #[cfg(target_os = "linux")]
    if direct_io {
        use std::os::unix::fs::OpenOptionsExt;
        let align = super::uring_io::DIRECT_IO_ALIGN;
        let align_u64 = align as u64;
        let has_aligned_chunk = writes
            .iter()
            .any(|(run, bytes)| (run.start * entry.block_size) % align_u64 == 0 && bytes.len() >= align);
        let mut direct_file = if has_aligned_chunk {
            match std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .custom_flags(libc::O_DIRECT)
                .open(&entry.path)
            {
                Ok(f) if !super::uring_io::is_memory_backed_fs(&f) => Some(f),
                Ok(_) => None,
                Err(e) if e.raw_os_error() == Some(libc::EINVAL) => None,
                Err(e) => return Err(e),
            }
        } else {
            None
        };
        let mut sized = false;
        if let Some(ref df) = direct_file {
            df.set_len(entry.object_size)?;
            sized = true;
        }
        let mut buffered_file: Option<std::fs::File> = None;
        let mut buffered_spans: Vec<(u64, usize)> = Vec::new();
        for (run, bytes) in writes {
            let offset = run.start * entry.block_size;
            let aligned_len = if direct_file.is_some() && offset % align_u64 == 0 {
                bytes.len() & !(align - 1)
            } else {
                0
            };
            let mut wrote_direct = false;
            if aligned_len > 0
                && let Some(ref df) = direct_file
            {
                let aligned_buf = super::uring_io::AlignedBuf::from_slice(&bytes[..aligned_len])?;
                match pwrite_all(df, aligned_buf.as_slice(), offset) {
                    Ok(()) => wrote_direct = true,
                    Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
                        direct_file = None;
                    }
                    Err(e) => return Err(e),
                }
            }
            let rem_start = if wrote_direct { aligned_len } else { 0 };
            if rem_start < bytes.len() {
                let rem_off = offset + rem_start as u64;
                let rem = &bytes[rem_start..];
                if buffered_file.is_none() {
                    let f = std::fs::OpenOptions::new()
                        .write(true)
                        .create(true)
                        .truncate(false)
                        .open(&entry.path)?;
                    if !sized {
                        f.set_len(entry.object_size)?;
                        sized = true;
                    }
                    buffered_file = Some(f);
                }
                let bf = buffered_file.as_ref().unwrap();
                pwrite_all(bf, rem, rem_off)?;
                buffered_spans.push((rem_off, rem.len()));
            }
        }
        if let Some(ref bf) = buffered_file {
            super::uring_io::flush_and_drop_page_cache(bf, &buffered_spans);
        }
        return Ok(());
    }
    let _ = direct_io;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&entry.path)?;
    file.set_len(entry.object_size)?;
    for (run, bytes) in writes {
        pwrite_all(&file, bytes, run.start * entry.block_size)?;
    }
    Ok(())
}

/// Remove a file found at startup that no entry owns (`what` names why it
/// is not adopted). Startup loading runs alongside queries, so the check and
/// the remove go through the pending-unlink guard like an eviction: a cold
/// reader could otherwise insert an entry for the key and fill this very
/// file between them, then serve the holes of the file recreated after it.
fn remove_unowned(bucket: &Bucket, key: &str, path: &Path, what: &str) {
    let key: Arc<str> = {
        let index = bucket.index.write();
        if index.entries.contains_key(key) {
            return;
        }
        let key: Arc<str> = Arc::from(key);
        bucket.pend_unlink(&key);
        key
    };
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => log::warn!(
            "[BlockCache] remove {what} cache file {}: {e}",
            path.display()
        ),
    }
    release_unlink(&bucket.unlinking, &key);
}

/// Whether the opened file still has a directory entry.
#[cfg(unix)]
fn still_linked(file: &std::fs::File) -> bool {
    use std::os::unix::fs::MetadataExt;
    file.metadata().is_ok_and(|meta| meta.nlink() > 0)
}

#[cfg(not(unix))]
fn still_linked(_file: &std::fs::File) -> bool {
    false
}

/// Remove the cache files of `entries` on the blocking pool, then release
/// their keys from `bucket`'s pending unlinks. The caller registered them
/// with [`Bucket::pend_unlinks`] in the critical section that took them out
/// of the index, so no new entry for these keys exists until this runs.
fn unlink_later(bucket: &Bucket, entries: Vec<Arc<Entry>>) {
    if entries.is_empty() {
        return;
    }
    let files: Vec<(PendingUnlink, PathBuf)> = entries
        .iter()
        .map(|e| {
            super::uring_io::invalidate_fd(&e.path);
            let pending = PendingUnlink {
                unlinking: Arc::clone(&bucket.unlinking),
                key: Arc::clone(&e.key),
            };
            (pending, e.path.clone())
        })
        .collect();
    tokio::task::spawn_blocking(move || {
        for (pending, path) in files {
            super::uring_io::invalidate_fd(&path);
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => log::warn!("[BlockCache] remove {}: {e}", path.display()),
            }
            // Released after a failed remove too: a file left in place keeps
            // the object's own bytes, and a new entry serves only the blocks
            // it writes itself.
            drop(pending);
        }
    });
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::AtomicUsize, time::Duration};

    use futures::FutureExt;

    use super::*;

    const BS: u64 = 64 * 1024;

    /// A deterministic "object store": `fetch` returns the clipped range and
    /// counts calls/bytes like S3 would see them.
    struct Remote {
        data: Bytes,
        calls: AtomicUsize,
        bytes: AtomicU64,
    }

    impl Remote {
        fn new(len: usize) -> Arc<Self> {
            // A fast repeating pattern with the same 251-byte cycle as the
            // one-byte-at-a-time form it replaces.
            let cycle: Vec<u8> = (0..251u32).map(|i| (i * 7 % 251) as u8).collect();
            let mut data = Vec::with_capacity(len);
            while data.len() + cycle.len() <= len {
                data.extend_from_slice(&cycle);
            }
            data.extend_from_slice(&cycle[..len % cycle.len()]);
            Arc::new(Self {
                data: Bytes::from(data),
                calls: AtomicUsize::new(0),
                bytes: AtomicU64::new(0),
            })
        }

        fn fetcher(self: &Arc<Self>) -> impl Fn(Range<u64>) -> FetchFuture + Sync + use<> {
            let remote = Arc::clone(self);
            move |range: Range<u64>| {
                let remote = Arc::clone(&remote);
                async move {
                    let size = remote.data.len() as u64;
                    if range.start >= size {
                        return Err(object_store::Error::NotFound {
                            path: "remote".into(),
                            source: Box::new(std::io::Error::other("start too large")),
                        });
                    }
                    let end = range.end.min(size);
                    remote.calls.fetch_add(1, Ordering::Relaxed);
                    remote.bytes.fetch_add(end - range.start, Ordering::Relaxed);
                    Ok(Fetched {
                        bytes: remote.data.slice(range.start as usize..end as usize),
                        object_size: size,
                    })
                }
                .boxed()
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }
    }

    /// Prod's default fill queue budget; big enough that no test fill is
    /// dropped unless it asks for a tiny budget.
    const FILL_BUDGET: u64 = 256 << 20;

    /// `prepare_root` is the [`init`] seam: tests inject a fixed boot id so
    /// they never touch `/proc`.
    fn cache_with_boot_id(dir: &Path, max_size: u64, boot_id: &str) -> Arc<BlockCache> {
        prepare_root(dir, BS, Some(boot_id)).unwrap();
        BlockCache::new(
            dir.to_path_buf(),
            BS,
            max_size,
            BS,
            "time_lru",
            1,
            FILL_BUDGET,
        )
    }

    fn cache_with_block_size(dir: &Path, max_size: u64, bs: u64) -> Arc<BlockCache> {
        prepare_root(dir, bs, Some("test-boot")).unwrap();
        BlockCache::new(
            dir.to_path_buf(),
            bs,
            max_size,
            bs,
            "time_lru",
            1,
            FILL_BUDGET,
        )
    }

    /// A cache whose fill queue admits at most `fill_budget` bytes.
    fn cache_with_fill_budget(dir: &Path, max_size: u64, fill_budget: u64) -> Arc<BlockCache> {
        prepare_root(dir, BS, Some("test-boot")).unwrap();
        BlockCache::new(
            dir.to_path_buf(),
            BS,
            max_size,
            BS,
            "time_lru",
            1,
            fill_budget,
        )
    }

    fn cache(dir: &Path, max_size: u64) -> Arc<BlockCache> {
        cache_with_boot_id(dir, max_size, "test-boot")
    }

    /// Wait until every queued fill landed (or was skipped/failed): a read
    /// returns before its fill is written, so a test that then expects a
    /// hit, accounted bytes or the file's contents settles the queue first.
    /// Reload adoption needs a filesystem that keeps holes after writeback
    /// (ext4, XFS). APFS zero-fills small holes, so there the cache wipes its
    /// root instead and these tests are skipped; they run on Linux.
    fn keeps_holes(dir: &Path) -> bool {
        let keeps = hole_probe(dir).unwrap();
        // Linux test filesystems (ext4, XFS, overlayfs, tmpfs) keep holes; a
        // failing probe there is a regression, not a reason to skip.
        #[cfg(target_os = "linux")]
        assert!(keeps, "{} must keep holes after writeback", dir.display());
        if !keeps {
            eprintln!(
                "skipped: {} does not keep holes after writeback",
                dir.display()
            );
        }
        keeps
    }

    async fn settle(cache: &BlockCache) {
        for _ in 0..1000 {
            if cache.pending_fill_bytes() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("fill queue did not drain");
    }

    /// Wait for an asynchronous unlink.
    async fn wait_gone(path: &Path) {
        for _ in 0..200 {
            if !path.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("{} still exists", path.display());
    }

    /// The file is gone and its pending unlink is released, so the key
    /// caches again. The release follows the remove, so the file can be gone
    /// while the key is still pending.
    async fn wait_unlinked(cache: &BlockCache, path: &Path, key: &str) {
        wait_gone(path).await;
        for _ in 0..200 {
            if !cache.bucket(key).unlink_pending(key) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the unlink of {key} is still pending");
    }

    const KEY: &str = "files/org/logs/stream/2026/10/08/11/a.vix";

    fn cache_with_strategy(dir: &Path, max_size: u64, strategy: &str) -> Arc<BlockCache> {
        BlockCache::new(
            dir.to_path_buf(),
            BS,
            max_size,
            BS,
            strategy,
            1,
            FILL_BUDGET,
        )
    }

    /// Exercise actual reads, queued writes and capacity eviction, not just
    /// the ordering container. Insertion alone must not throttle the first hit.
    async fn check_hit_eviction(strategy: &str, old_hour: bool, keep_a: bool) {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache_with_strategy(dir.path(), 2 * BS, strategy);
        let remote = Remote::new(BS as usize);
        let fetch = remote.fetcher();
        let a = if old_hour {
            "files/org/logs/stream/2026/10/08/10/a.vix"
        } else {
            KEY
        };
        let b = "files/org/logs/stream/2026/10/08/11/b.vix";
        let c = "files/org/logs/stream/2026/10/08/11/c.vix";
        for key in [a, b] {
            cache.read_through(key, 0..BS, None, &fetch).await.unwrap();
            settle(&cache).await;
        }
        let hit = cache.read_through(a, 0..BS, None, &fetch).await.unwrap();
        assert_eq!(hit.outcome, Outcome::Hit);
        assert_eq!(hit.bytes, remote.data);
        assert_eq!(remote.calls(), 2);
        cache.read_through(c, 0..BS, None, &fetch).await.unwrap();
        settle(&cache).await;
        assert_eq!(cache.stats(), (2 * BS, 2 * BS, 2));
        assert_eq!(cache.get_entry(a).is_some(), keep_a, "{strategy}: A");
        assert_eq!(cache.get_entry(b).is_some(), !keep_a, "{strategy}: B");
        assert!(cache.get_entry(c).is_some());
        if strategy == "fifo" {
            assert_eq!(cache.bucket(a).touch_write_locks.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn release_percent_default_is_exact_and_arithmetic_does_not_wrap() {
        for capacity in [0, 1, 99, 100, 101, 65_536, 64 << 30, u64::MAX] {
            assert_eq!(release_size(capacity, 10, BS), (capacity / 10).max(BS));
            for percent in [1, 5, 10, 50] {
                let expected = (u128::from(capacity) * percent as u128 / 100).max(u128::from(BS));
                assert_eq!(u128::from(release_size(capacity, percent, BS)), expected);
            }
        }
    }

    #[tokio::test]
    async fn release_percent_controls_actual_capacity_eviction() {
        for percent in [1, 5, 10, 50] {
            let dir = tempfile::tempdir().unwrap();
            let max_size = 100 * BS;
            let cache = BlockCache::new(
                dir.path().to_path_buf(),
                BS,
                max_size,
                release_size(max_size, percent, BS),
                "fifo",
                1,
                FILL_BUDGET,
            );
            let remote = Remote::new(BS as usize);
            let fetch = remote.fetcher();
            for i in 0..100 {
                cache
                    .read_through(&format!("files/release/logs/{i}"), 0..BS, None, &fetch)
                    .await
                    .unwrap();
                settle(&cache).await;
            }
            assert_eq!(cache.stats().1, max_size);
            let batches = metrics::QUERY_DISK_BLOCK_CACHE_EVICTION_BATCHES_TOTAL.get();
            let bytes = metrics::QUERY_DISK_BLOCK_CACHE_EVICTION_BYTES_TOTAL.get();
            cache
                .read_through("files/release/logs/overflow", 0..BS, None, &fetch)
                .await
                .unwrap();
            settle(&cache).await;
            let released = percent as u64 * BS;
            assert_eq!(cache.stats().1, 101 * BS - released, "{percent}%");
            assert_eq!(cache.stats().2, 101 - percent);
            for i in 0..percent {
                assert!(
                    cache
                        .get_entry(&format!("files/release/logs/{i}"))
                        .is_none()
                );
            }
            assert!(metrics::QUERY_DISK_BLOCK_CACHE_EVICTION_BATCHES_TOTAL.get() > batches);
            assert!(metrics::QUERY_DISK_BLOCK_CACHE_EVICTION_BYTES_TOTAL.get() >= bytes + released);
        }
    }

    #[tokio::test]
    async fn eviction_covers_existing_overage_and_at_least_one_block() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache_with_strategy(dir.path(), 2 * BS, "fifo");
        if !keeps_holes(dir.path()) {
            return;
        }
        // Startup adoption does not trigger eviction. Adopt real dense files
        // above capacity, then exercise the next queued fill's eviction.
        for i in 0..5 {
            let key = format!("files/overage/logs/{i}");
            let path = cache.path_for(&key);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, vec![1; BS as usize]).unwrap();
            assert!(cache.adopt_file(&key, &path));
        }
        let remote = Remote::new(BS as usize);
        let fetch = remote.fetcher();
        cache
            .read_through("files/overage/logs/new", 0..BS, None, &fetch)
            .await
            .unwrap();
        settle(&cache).await;
        assert_eq!(cache.stats(), (2 * BS, 2 * BS, 2));
        cache.evict(&cache.buckets[0], 0);
        assert_eq!(cache.stats(), (2 * BS, BS, 1));
    }

    #[tokio::test]
    async fn bucket_usage_extrema_include_empty_buckets_without_labels() {
        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::new(
            dir.path().to_path_buf(),
            BS,
            10 * BS,
            BS,
            "fifo",
            3,
            FILL_BUDGET,
        );
        assert_eq!(cache.bucket_usage_bounds(), (0, 0));
        cache.buckets[0].cur_size.store(BS, Ordering::Relaxed);
        cache.buckets[1].cur_size.store(3 * BS, Ordering::Relaxed);
        assert_eq!(cache.bucket_usage_bounds(), (0, 3 * BS));
        cache.buckets[2].cur_size.store(2 * BS, Ordering::Relaxed);
        assert_eq!(cache.bucket_usage_bounds(), (BS, 3 * BS));
        cache.update_bucket_usage_metrics();
        assert_eq!(
            metrics::QUERY_DISK_BLOCK_CACHE_BUCKET_USED_BYTES_MIN.get(),
            BS as i64
        );
        assert_eq!(
            metrics::QUERY_DISK_BLOCK_CACHE_BUCKET_USED_BYTES_MAX.get(),
            (3 * BS) as i64
        );
    }

    #[tokio::test]
    async fn lru_hit_promotes_before_capacity_eviction() {
        check_hit_eviction("lru", false, true).await;
    }

    #[tokio::test]
    async fn time_lru_same_hour_hit_promotes_before_capacity_eviction() {
        check_hit_eviction("time_lru", false, true).await;
    }

    #[tokio::test]
    async fn time_lru_old_hour_hit_does_not_cross_hours() {
        check_hit_eviction("time_lru", true, false).await;
    }

    #[tokio::test]
    async fn fifo_hit_keeps_insertion_order_without_touch_locks() {
        check_hit_eviction("fifo", false, false).await;
    }

    #[tokio::test]
    async fn lru_partial_hit_promotes_before_capacity_eviction() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache_with_strategy(dir.path(), 4 * BS, "lru");
        let remote = Remote::new((2 * BS) as usize);
        let fetch = remote.fetcher();
        let b = "files/org/logs/stream/2026/10/08/11/b.vix";
        let c = "files/org/logs/stream/2026/10/08/11/c.vix";
        cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
        settle(&cache).await;
        cache
            .read_through(b, 0..2 * BS, None, &fetch)
            .await
            .unwrap();
        settle(&cache).await;
        let read = cache
            .read_through(KEY, 0..2 * BS, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Partial);
        assert_eq!(read.bytes, remote.data);
        settle(&cache).await;
        cache
            .read_through(c, 0..2 * BS, None, &fetch)
            .await
            .unwrap();
        settle(&cache).await;
        assert!(cache.get_entry(KEY).is_some());
        assert!(cache.get_entry(b).is_none());
        assert!(cache.get_entry(c).is_some());
        assert_eq!(cache.stats(), (4 * BS, 4 * BS, 2));
    }

    #[tokio::test]
    async fn touch_interval_concurrent_hits_take_one_write_lock() {
        for strategy in ["lru", "time_lru"] {
            let dir = tempfile::tempdir().unwrap();
            let cache = cache_with_strategy(dir.path(), 2 * BS, strategy);
            let (entry, _) = cache.insert_or_get(KEY, BS, true).unwrap();
            let barrier = std::sync::Barrier::new(8);
            let now = 100_000_000_000;
            let start = std::time::Instant::now();
            std::thread::scope(|scope| {
                for _ in 0..8 {
                    let cache = &cache;
                    let barrier = &barrier;
                    scope.spawn(|| {
                        barrier.wait();
                        for _ in 0..10_000 {
                            let entry = cache.get_entry(KEY).unwrap();
                            cache.touch_entry_at(&entry, now);
                        }
                    });
                }
            });
            let elapsed = start.elapsed();
            let bucket = cache.bucket(KEY);
            assert_eq!(bucket.touch_write_locks.load(Ordering::Relaxed), 1);
            assert_eq!(entry.last_touch.load(Ordering::Relaxed), now);
            // With a read guard held, these calls cannot take a write lock.
            {
                let _read_guard = bucket.index.read();
                assert!(!cache.touch_entry_at(&entry, now + TOUCH_INTERVAL_NANOS - 1));
                assert!(!cache.touch_entry_at(&entry, now - 1));
            }
            assert_eq!(bucket.touch_write_locks.load(Ordering::Relaxed), 1);
            assert!(cache.touch_entry_at(&entry, now + TOUCH_INTERVAL_NANOS));
            assert_eq!(bucket.touch_write_locks.load(Ordering::Relaxed), 2);
            eprintln!(
                "touch contention: strategy={strategy}, threads=8, lookups=80000, write_locks_in_interval=1, elapsed_ns={}",
                elapsed.as_nanos()
            );
        }
    }

    #[tokio::test]
    async fn repeated_real_hits_do_not_take_more_touch_write_locks() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache_with_strategy(dir.path(), 2 * BS, "lru");
        let remote = Remote::new(BS as usize);
        let fetch = remote.fetcher();
        cache.read_through(KEY, 0..100, None, &fetch).await.unwrap();
        settle(&cache).await;
        for _ in 0..100 {
            let read = cache.read_through(KEY, 0..100, None, &fetch).await.unwrap();
            assert_eq!(read.outcome, Outcome::Hit);
        }
        assert_eq!(
            cache.bucket(KEY).touch_write_locks.load(Ordering::Relaxed),
            1
        );
        assert_eq!(remote.calls(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn touch_racing_eviction_never_revives_or_accounts_an_old_generation() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache_with_strategy(dir.path(), 2 * BS, "lru");
        let remote = Remote::new(BS as usize);
        let fetch = remote.fetcher();
        for _ in 0..32 {
            cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
            settle(&cache).await;
            let entry = cache.get_entry(KEY).unwrap();
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let toucher = {
                let cache = Arc::clone(&cache);
                let entry = Arc::clone(&entry);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    for now in [1, 61, 121, 181] {
                        cache.touch_entry_at(&entry, now * 1_000_000_000);
                    }
                })
            };
            barrier.wait();
            cache.evict(cache.bucket(KEY), BS);
            toucher.join().unwrap();
            assert!(!cache.touch_entry_at(&entry, 241_000_000_000));
            assert_eq!(cache.stats(), (2 * BS, 0, 0));
            assert_eq!(cache.bucket(KEY).index.read().order.len(), 0);
            wait_unlinked(&cache, &entry.path, KEY).await;

            // A stale Arc must not promote a replacement, either. A second
            // object makes an accidental successor promotion observable.
            cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
            settle(&cache).await;
            let successor = cache.get_entry(KEY).unwrap();
            assert!(!Arc::ptr_eq(&entry, &successor));
            let other = "files/org/logs/stream/2026/10/08/11/other.vix";
            cache
                .read_through(other, 0..BS, None, &fetch)
                .await
                .unwrap();
            settle(&cache).await;
            assert!(!cache.touch_entry_at(&entry, 301_000_000_000));
            assert_eq!(cache.stats(), (2 * BS, 2 * BS, 2));
            cache.evict(cache.bucket(KEY), BS);
            assert!(cache.get_entry(KEY).is_none());
            assert!(cache.get_entry(other).is_some());
            cache.evict(cache.bucket(KEY), BS);
            assert_eq!(cache.stats(), (2 * BS, 0, 0));
            assert_eq!(cache.bucket(KEY).index.read().order.len(), 0);
            wait_unlinked(&cache, &successor.path, KEY).await;
            wait_unlinked(&cache, &cache.path_for(other), other).await;
        }
    }

    #[test]
    fn age_buckets_validate_dates_boundaries_and_future_hours() {
        let hour = data_hour(KEY);
        assert_eq!(
            hour,
            chrono::DateTime::parse_from_rfc3339("2026-10-08T11:00:00Z")
                .unwrap()
                .timestamp()
        );
        for (seconds, label) in [
            (-1, "lt1h"),
            (0, "lt1h"),
            (3599, "lt1h"),
            (3600, "1h_6h"),
            (21599, "1h_6h"),
            (21600, "6h_24h"),
            (86399, "6h_24h"),
            (86400, "1d_3d"),
            (259199, "1d_3d"),
            (259200, "3d_7d"),
            (604799, "3d_7d"),
            (604800, "gt7d"),
        ] {
            assert_eq!(age_label(hour, hour + seconds), label);
        }
        for key in [
            "invalid",
            "files/org/logs/stream/2026/02/30/11/a.vix",
            "files/org/logs/stream/2026/10/08/24/a.vix",
        ] {
            assert_eq!(data_hour(key), UNKNOWN_DATA_HOUR);
            assert_eq!(age_label(data_hour(key), hour), "unknown");
        }
        assert_eq!(age_label(hour, i64::MAX), "gt7d");
        assert_eq!(age_label(hour, i64::MIN), "lt1h");
    }

    /// A child runs this test alone: global Prometheus counters must not be
    /// reset, or compared against deltas polluted by parallel cache tests.
    #[test]
    fn age_metrics_count_hit_fill_and_evicted_present_bytes() {
        const CHILD: &str = "ZO_BLOCK_AGE_METRIC_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "cache::file_data::block::tests::age_metrics_count_hit_fill_and_evicted_present_bytes",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let cache = cache_with_strategy(dir.path(), 4 * BS, "lru");
            let remote = Remote::new((2 * BS) as usize);
            let fetch = remote.fetcher();
            let now = chrono::Utc::now();
            for (hours, age) in [
                (-2, "lt1h"),
                (2, "1h_6h"),
                (12, "6h_24h"),
                (48, "1d_3d"),
                (96, "3d_7d"),
                (192, "gt7d"),
                (-1, "unknown"),
            ] {
                // A future hour makes lt1h independent of the test crossing
                // a wall-clock hour boundary; exact boundaries are tested above.
                let key = if hours == -1 {
                    "unknown-age.vix".to_string()
                } else {
                    format!(
                        "files/org/logs/stream/{}/age.vix",
                        (now - chrono::Duration::hours(hours)).format("%Y/%m/%d/%H")
                    )
                };
                let counter = |event| {
                    metrics::QUERY_DISK_BLOCK_CACHE_AGE_BYTES_TOTAL
                        .with_label_values(&[event, age])
                        .get()
                };
                let before = [counter("hit"), counter("fill"), counter("evict")];
                cache.read_through(&key, 0..BS, None, &fetch).await.unwrap();
                settle(&cache).await;
                let hit = cache
                    .read_through(&key, 0..123, None, &fetch)
                    .await
                    .unwrap();
                assert_eq!(hit.outcome, Outcome::Hit);
                let partial = cache
                    .read_through(&key, 0..2 * BS, None, &fetch)
                    .await
                    .unwrap();
                assert_eq!(partial.outcome, Outcome::Partial);
                settle(&cache).await;
                cache.evict(cache.bucket(&key), 1);
                assert_eq!(counter("hit") - before[0], 123 + BS, "{age} hit");
                assert_eq!(counter("fill") - before[1], 2 * BS, "{age} fill");
                assert_eq!(counter("evict") - before[2], 2 * BS, "{age} evict");
                assert_eq!(cache.stats(), (4 * BS, 0, 0));
            }

            let counter = |event| {
                metrics::QUERY_DISK_BLOCK_CACHE_AGE_BYTES_TOTAL
                    .with_label_values(&[event, "unknown"])
                    .get()
            };
            let before = [counter("hit"), counter("fill"), counter("evict")];
            let key = "fallback-age.vix";
            cache.read_through(key, 0..BS, None, &fetch).await.unwrap();
            settle(&cache).await;
            std::fs::remove_file(cache.path_for(key)).unwrap();
            let fallback = cache.read_through(key, 0..123, None, &fetch).await.unwrap();
            assert_eq!(fallback.outcome, Outcome::Miss);
            assert_eq!(counter("hit"), before[0], "failed local IO is not a hit");
            assert_eq!(counter("fill") - before[1], BS + 123);
            assert_eq!(
                counter("evict"),
                before[2],
                "IO invalidation is not capacity eviction"
            );

            let drop_dir = tempfile::tempdir().unwrap();
            let dropping =
                BlockCache::new(drop_dir.path().to_path_buf(), BS, 4 * BS, BS, "lru", 1, 1);
            let before = counter("fill");
            dropping
                .read_through("dropped-age.vix", 0..BS, None, &fetch)
                .await
                .unwrap();
            assert_eq!(dropping.stats().1, 0);
            assert_eq!(
                counter("fill") - before,
                BS,
                "remote bytes count even when the queue drops a fill"
            );
        });
    }

    #[test]
    fn entry_metadata_memory_increment() {
        // Mirror the previous fields solely to measure Rust's actual layout,
        // including padding, on the test target rather than summing field sizes.
        #[allow(dead_code)]
        struct Before {
            key: Arc<str>,
            path: PathBuf,
            object_size: u64,
            block_size: u64,
            state: Mutex<State>,
        }
        let before = std::mem::size_of::<Before>();
        let after = std::mem::size_of::<Entry>();
        assert_eq!(after - before, 2 * std::mem::size_of::<u64>());
        eprintln!(
            "Entry layout: before={before}, after={after}, added={} bytes",
            after - before
        );
    }

    /// The server keeps the tier in [`GLOBAL`], so it outlives the runtime
    /// that owns its fill writers: that runtime can only shut down after
    /// [`shutdown`] closes the queue. A fill written before stays served.
    #[test]
    fn closing_the_fill_queue_lets_the_owning_runtime_shut_down() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        let cache = rt.block_on(async {
            let cache = cache(dir.path(), 1 << 30);
            cache
                .read_through(KEY, 0..1000, None, &fetch)
                .await
                .unwrap();
            settle(&cache).await;
            cache
        });

        cache.fills.close();
        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(rt);
            dropped_tx.send(()).ok();
        });
        assert!(
            dropped_rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            "dropping the runtime still waits on the fill writers"
        );

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let read = rt
            .block_on(cache.read_through(KEY, 0..1000, None, &fetch))
            .unwrap();
        assert_eq!(read.outcome, Outcome::Hit);
        assert_eq!(read.bytes, remote.data.slice(0..1000));
        assert_eq!(remote.calls(), 1);
    }

    /// An eviction unlinks the victim's file later, off the index lock, by
    /// path - and the next entry for the key uses the same path. Here that
    /// unlink is held back until the successor entry has filled the old
    /// inode; a later fill then recreates the path. The successor must still
    /// serve the object's bytes, never the recreated file's holes (zeros).
    #[test]
    fn a_late_unlink_of_an_evicted_entry_never_serves_holes_to_its_successor() {
        let dir = tempfile::tempdir().unwrap();
        // The fill writers park on all blocking threads but one; holding that
        // last one queues the eviction's unlink until the test releases it.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(FILL_WRITERS + 1)
            .enable_all()
            .build()
            .unwrap();
        let size = 64 * BS;
        let tail = size - 12 * BS..size;
        let tail_bytes =
            |remote: &Remote| remote.data.slice(tail.start as usize..tail.end as usize);
        let remote = Remote::new(size as usize);
        let fetch = remote.fetcher();
        rt.block_on(async {
            let cache = cache(dir.path(), 1 << 30);
            let path = cache.path_for(KEY);
            cache
                .read_through(KEY, tail.clone(), None, &fetch)
                .await
                .unwrap();
            settle(&cache).await;

            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                started_tx.send(()).ok();
                release_rx.recv().ok();
            });
            started_rx.await.unwrap();
            cache.evict(cache.bucket(KEY), u64::MAX);
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                path.exists(),
                "the unlink must still be queued for this test to reproduce the race"
            );

            let read = cache
                .read_through(KEY, tail.clone(), None, &fetch)
                .await
                .unwrap();
            assert_eq!(read.bytes, tail_bytes(&remote));
            settle(&cache).await;
            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            wait_unlinked(&cache, &path, KEY).await;

            let head = cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
            assert_eq!(head.bytes, remote.data.slice(0..BS as usize));
            settle(&cache).await;

            let read = cache
                .read_through(KEY, tail.clone(), None, &fetch)
                .await
                .unwrap();
            assert!(
                read.bytes == tail_bytes(&remote),
                "tail served from the cache does not match the object ({} of {} bytes are zero)",
                read.bytes.iter().filter(|b| **b == 0).count(),
                read.bytes.len()
            );
            // Once the unlink is done the key caches again.
            settle(&cache).await;
            let again = cache
                .read_through(KEY, tail.clone(), None, &fetch)
                .await
                .unwrap();
            assert_eq!(again.outcome, Outcome::Hit);
            assert_eq!(again.bytes, tail_bytes(&remote));
        });
    }

    /// A reader that found blocks present opens the cache file by path only
    /// after its remote fetches. If its entry is evicted meanwhile, the
    /// unlink runs and a successor recreates the file, the path names a file
    /// with holes where the reader's present blocks were. The reader must
    /// still return the object's bytes, never those holes (zeros).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reader_evicted_mid_read_never_serves_a_successors_holes() {
        let dir = tempfile::tempdir().unwrap();
        let size = 64 * BS;
        let tail = size - 12 * BS..size;
        let remote = Remote::new(size as usize);
        let fetch = remote.fetcher();
        let cache = cache(dir.path(), 1 << 30);
        let path = cache.path_for(KEY);
        cache
            .read_through(KEY, tail.clone(), None, &fetch)
            .await
            .unwrap();
        settle(&cache).await;

        // The reader's fetch of block 0 parks until released: its tail is
        // planned from the file, and the file read waits behind the fetch.
        let entered = Arc::new(tokio::sync::Semaphore::new(0));
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let gated = {
            let inner = remote.fetcher();
            let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
            move |range: Range<u64>| -> FetchFuture {
                let fetched = inner(range.clone());
                let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
                async move {
                    if range.start == 0 {
                        entered.add_permits(1);
                        release.acquire().await.unwrap().forget();
                    }
                    fetched.await
                }
                .boxed()
            }
        };
        let reader = {
            let cache = Arc::clone(&cache);
            let ranges = [0..BS, tail.clone()];
            tokio::spawn(async move { cache.read_through_many(KEY, &ranges, None, &gated).await })
        };
        entered.acquire().await.unwrap().forget();

        cache.evict(cache.bucket(KEY), u64::MAX);
        wait_unlinked(&cache, &path, KEY).await;
        // A successor recreates the file with one block of its own.
        cache
            .read_through(KEY, 30 * BS..31 * BS, None, &fetch)
            .await
            .unwrap();
        settle(&cache).await;
        assert!(path.exists(), "the successor must have recreated the file");

        release.add_permits(1);
        let read = reader.await.unwrap().unwrap();
        assert_eq!(read.bytes[0], remote.data.slice(0..BS as usize));
        let want = remote.data.slice(tail.start as usize..tail.end as usize);
        assert!(
            read.bytes[1] == want,
            "tail does not match the object ({} of {} bytes are zero)",
            read.bytes[1].iter().filter(|b| **b == 0).count(),
            read.bytes[1].len()
        );
    }

    /// Startup loading scans a file off the index lock. Here the entry that
    /// owned the file is evicted, the scan reads the file, and the unlink
    /// finishes before the scan is published: the scanned bits describe a
    /// deleted inode. Published, they would let a later fill recreate the
    /// path with holes where those bits claim data. They must be dropped.
    #[test]
    fn a_scan_whose_file_was_unlinked_meanwhile_is_not_adopted() {
        let dir = tempfile::tempdir().unwrap();
        // As above: holding the last blocking thread queues the unlink.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(FILL_WRITERS + 1)
            .enable_all()
            .build()
            .unwrap();
        let size = 64 * BS;
        let tail = size - 12 * BS..size;
        let remote = Remote::new(size as usize);
        let fetch = remote.fetcher();
        let want = remote.data.slice(tail.start as usize..tail.end as usize);
        rt.block_on(async {
            let cache = cache(dir.path(), 1 << 30);
            let path = cache.path_for(KEY);
            cache
                .read_through(KEY, tail.clone(), None, &fetch)
                .await
                .unwrap();
            settle(&cache).await;

            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                started_tx.send(()).ok();
                release_rx.recv().ok();
            });
            started_rx.await.unwrap();
            cache.evict(cache.bucket(KEY), u64::MAX);
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                path.exists(),
                "the unlink must still be queued for this test to reproduce the race"
            );
            let adoption = cache
                .scan_adoption(KEY, &path)
                .expect("the file with the tail is adoptable");

            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            wait_unlinked(&cache, &path, KEY).await;
            assert!(
                !cache.publish_adoption(adoption),
                "the scan of an unlinked file was adopted"
            );
            assert!(cache.get_entry(KEY).is_none());

            // The key caches again from scratch: a head fill recreates the
            // file, and the tail is the object's, not that file's holes.
            let head = cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
            assert_eq!(head.bytes, remote.data.slice(0..BS as usize));
            settle(&cache).await;
            let read = cache
                .read_through(KEY, tail.clone(), None, &fetch)
                .await
                .unwrap();
            assert!(
                read.bytes == want,
                "tail does not match the object ({} of {} bytes are zero)",
                read.bytes.iter().filter(|b| **b == 0).count(),
                read.bytes.len()
            );
        });
    }

    /// The caller's `owner` holds its fetch permit. A read whose local read
    /// failed falls back to object storage, and that fetch must still run
    /// under the owner; the owner is released once the read returns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_remote_fallback_runs_under_the_readers_owner() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
        settle(&cache).await;
        // The block is present, but the file is gone: the read plans it from
        // the file, fails with NotFound and falls back.
        std::fs::remove_file(cache.path_for(KEY)).unwrap();

        let owner: Arc<dyn Send + Sync> = Arc::new(());
        let alive = Arc::downgrade(&owner);
        let fallbacks = Arc::new(AtomicUsize::new(0));
        let checking = {
            let inner = remote.fetcher();
            let (alive, fallbacks) = (alive.clone(), Arc::clone(&fallbacks));
            move |range: Range<u64>| -> FetchFuture {
                assert!(
                    alive.upgrade().is_some(),
                    "the remote fallback runs after the owner was released"
                );
                fallbacks.fetch_add(1, Ordering::Relaxed);
                inner(range)
            }
        };
        let read = cache
            .read_through(KEY, 0..BS, Some(owner), &checking)
            .await
            .unwrap();
        assert_eq!(read.bytes, remote.data.slice(0..BS as usize));
        assert_eq!(fallbacks.load(Ordering::Relaxed), 1);
        assert!(alive.upgrade().is_none(), "the owner outlived the read");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_miss_releases_owner_on_return_without_waiting_for_fill_write() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        let owner: Arc<dyn Send + Sync> = Arc::new(());
        let alive = Arc::downgrade(&owner);
        let read = cache
            .read_through(KEY, 0..BS, Some(owner), &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Miss);
        assert_eq!(read.bytes, remote.data.slice(0..BS as usize));
        assert!(
            alive.upgrade().is_none(),
            "cold miss owner must be released immediately on read return, not pinned by FillQueue"
        );
        settle(&cache).await;
        let warm = cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
        assert_eq!(warm.outcome, Outcome::Hit);
        assert_eq!(warm.bytes, remote.data.slice(0..BS as usize));
    }

    /// The caller's `owner` holds its fetch admission (byte and count
    /// permits). A read abandoned while its local read still waits for a
    /// blocking thread - the fetch timeout, a cancelled query - must give
    /// the owner back at that moment, not when a thread gets round to the
    /// queued read: with every blocking thread held by work that waits for
    /// that admission, no thread ever does, deadlocking the entire blocking
    /// pool until restart.
    #[test]
    fn an_abandoned_read_releases_its_owner_while_no_blocking_thread_is_free() {
        let dir = tempfile::tempdir().unwrap();
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        // The fill writers hold blocking threads for the cache's lifetime;
        // they live on their own runtime, off the pool under test.
        let writers = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let cache = writers.block_on(async {
            let cache = cache(dir.path(), 1 << 30);
            cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
            settle(&cache).await;
            cache
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (started, ready) = std::sync::mpsc::channel();
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                blocked.recv().unwrap();
            });
            ready.recv().unwrap();
            let owner: Arc<dyn Send + Sync> = Arc::new(());
            let alive = Arc::downgrade(&owner);
            // The block is present: the read is one local read, queued
            // behind the only blocking thread.
            let mut read = Box::pin(cache.read_through(KEY, 0..BS, Some(owner), &fetch));
            assert!(futures::poll!(&mut read).is_pending());
            assert!(alive.upgrade().is_some());
            drop(read);
            assert!(
                alive.upgrade().is_none(),
                "the abandoned read's owner stays held by its queued local read"
            );
            release.send(()).unwrap();
            blocker.await.unwrap();
        });
        assert_eq!(remote.calls(), 1, "the abandoned read fetched nothing");
        drop(cache);
    }

    /// A pending unlink whose task never runs - here it cannot even be
    /// spawned, outside any runtime - releases its key: the remove can no
    /// longer happen, and the key must not stay uncacheable.
    #[test]
    fn an_unlink_that_never_runs_releases_its_key() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        let cache = rt.block_on(async {
            let cache = cache(dir.path(), 1 << 30);
            cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
            settle(&cache).await;
            cache
        });
        let path = cache.path_for(KEY);

        let spawned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cache.evict(cache.bucket(KEY), u64::MAX);
        }));
        assert!(
            spawned.is_err(),
            "the unlink must fail to spawn off the runtime"
        );
        assert!(cache.get_entry(KEY).is_none());
        assert!(
            !cache.bucket(KEY).unlink_pending(KEY),
            "an unlink that never ran left its key pending"
        );
        assert!(path.exists(), "the unlink never ran, so the file stays");

        rt.block_on(async {
            let cold = cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
            assert_eq!(cold.outcome, Outcome::Miss);
            settle(&cache).await;
            let warm = cache.read_through(KEY, 0..BS, None, &fetch).await.unwrap();
            assert_eq!(warm.outcome, Outcome::Hit);
            assert_eq!(warm.bytes, remote.data.slice(0..BS as usize));
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_read_fills_aligned_blocks_then_hits() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();

        let read = cache
            .read_through(KEY, 100..1000, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Miss);
        assert_eq!(read.bytes, remote.data.slice(100..1000));
        assert_eq!(read.object_size, 1 << 20);
        assert_eq!(read.remote_bytes, BS, "one aligned block");
        assert_eq!(remote.calls(), 1);
        // The fill is write-behind: presence and accounting follow the write.
        settle(&cache).await;
        assert_eq!(cache.stats(), (1 << 30, BS, 1));

        let read = cache
            .read_through(KEY, 100..1000, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Hit);
        assert_eq!(read.bytes, remote.data.slice(100..1000));
        assert_eq!(read.remote_bytes, 0);
        assert_eq!(remote.calls(), 1, "a hit never touches the remote");

        // Straddles the present block and the next one.
        let read = cache
            .read_through(KEY, 60_000..70_000, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Partial);
        assert_eq!(read.bytes, remote.data.slice(60_000..70_000));
        assert_eq!(read.remote_bytes, BS);
        assert_eq!(remote.calls(), 2);
        settle(&cache).await;
        assert_eq!(cache.stats().1, 2 * BS);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn last_block_is_clipped_and_range_end_past_eof_is_clipped() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(100_000);
        let fetch = remote.fetcher();

        let read = cache
            .read_through(KEY, 90_000..100_000, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.bytes, remote.data.slice(90_000..100_000));
        assert_eq!(
            read.remote_bytes,
            100_000 - BS,
            "last block clipped to the object"
        );
        settle(&cache).await;
        assert_eq!(cache.stats().1, 100_000 - BS);

        let read = cache
            .read_through(KEY, 90_000..200_000, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Hit);
        assert_eq!(read.bytes, remote.data.slice(90_000..100_000));

        let err = cache
            .read_through(KEY, 200_000..200_010, None, &fetch)
            .await
            .unwrap_err();
        assert!(matches!(err, object_store::Error::NotFound { .. }), "{err}");
        let empty = cache
            .read_through(KEY, 100_000..100_000, None, &fetch)
            .await
            .unwrap();
        assert!(empty.bytes.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_cold_readers_share_one_entry_and_account_once() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(1 << 20);
        let fetch: Arc<dyn Fn(Range<u64>) -> FetchFuture + Send + Sync> =
            Arc::new(remote.fetcher());

        let mut tasks = Vec::new();
        for i in 0..16u64 {
            let cache = Arc::clone(&cache);
            let fetch = Arc::clone(&fetch);
            let remote = Arc::clone(&remote);
            tasks.push(tokio::spawn(async move {
                let range = (i * 20_000)..(i * 20_000 + 50_000);
                let read = cache
                    .read_through(KEY, range.clone(), None, &*fetch)
                    .await
                    .unwrap();
                assert_eq!(
                    read.bytes,
                    remote.data.slice(range.start as usize..range.end as usize)
                );
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        settle(&cache).await;
        // Union of touched blocks: offsets 0..350_000 -> blocks 0..6 (6 blocks).
        let (_, used, entries) = cache.stats();
        assert_eq!(entries, 1);
        assert_eq!(used, 6 * BS, "overlapping fills never double count");
        let file = std::fs::File::open(dir.path().join(KEY)).unwrap();
        let buf = crate::cache::file_data::pread_vec(&file, 0, 6 * BS as usize).unwrap();
        assert_eq!(&buf[..], &remote.data[..6 * BS as usize]);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fill_survives_reload_and_restored_blocks_hit() {
        // Hole geometry that survives a close(): APFS back-fills holes
        // smaller than ~16 MiB when a write lands past them (prod's ext4
        // never does), so the gap between the two fetched blocks is
        // 32 MiB (512 blocks) here.
        let dir = tempfile::tempdir().unwrap();
        if !keeps_holes(dir.path()) {
            return;
        }
        let gap = 512 * BS;
        let tail = 12345; // a short last block
        let object_size = 2 * gap + tail as u64;
        let remote = Remote::new(object_size as usize);
        let fetch = remote.fetcher();
        {
            let cache = cache(dir.path(), 1 << 30);
            cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
            cache
                .read_through(KEY, gap..gap + 10, None, &fetch)
                .await
                .unwrap();
            cache
                .read_through(KEY, object_size - 10..object_size, None, &fetch)
                .await
                .unwrap();
            // Let the write-behind fills land before the "process" ends.
            settle(&cache).await;
        }
        // The fills only ever put data in the page cache; a second process
        // reconstructs presence from the filesystem's own extents.
        let calls_before = remote.calls();
        let cache = cache(dir.path(), 1 << 30);
        assert_eq!(cache.load().await.unwrap(), 1);
        let (_, used, entries) = cache.stats();
        assert_eq!(entries, 1);
        // Block 0, block 512, and the clipped short tail block 1024.
        assert_eq!(used, BS + BS + tail as u64);
        let read = cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
        assert_eq!(read.outcome, Outcome::Hit);
        assert_eq!(read.bytes, remote.data.slice(0..10));
        let read = cache
            .read_through(KEY, gap..gap + 10, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Hit);
        assert_eq!(
            read.bytes,
            remote.data.slice(gap as usize..gap as usize + 10)
        );
        assert_eq!(remote.calls(), calls_before);
        // A region never fetched is still a miss after reload.
        let read = cache
            .read_through(KEY, 2 * BS..2 * BS + 100, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Miss);
        settle(&cache).await;
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn partially_written_block_is_absent_but_neighbours_present() {
        // A 32 MiB block size: the torn block's unwritten tail is then a
        // 32 MiB hole, which APFS keeps (it back-fills smaller holes on
        // close; prod's ext4 keeps any hole).
        let dir = tempfile::tempdir().unwrap();
        if !keeps_holes(dir.path()) {
            return;
        }
        let bs = 32 * 1024 * 1024;
        let object_size = 3 * bs;
        let remote = Remote::new(object_size as usize);
        let fetch = remote.fetcher();
        let cache = cache_with_block_size(dir.path(), 1 << 30, bs);
        cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
        cache
            .read_through(KEY, 2 * bs..2 * bs + 10, None, &fetch)
            .await
            .unwrap();
        settle(&cache).await;
        // Tear block 1: write only its head into the cache file, its tail
        // stays a hole.
        let path = dir.path().join(KEY);
        {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            pwrite_all(&file, &vec![0u8; 4096], bs).unwrap();
        }
        let file = std::fs::File::open(&path).unwrap();
        let (found_size, bits, present_bytes) = present_blocks(&file, bs).unwrap();
        assert_eq!(found_size, object_size);
        assert!(is_set(&bits, 0) && is_set(&bits, 2));
        assert!(!is_set(&bits, 1), "a torn block must not be present");
        assert_eq!(present_bytes, 2 * bs);

        // A later read refetches only the torn block.
        let calls = remote.calls();
        let read = cache
            .read_through(KEY, bs + 10..bs + 20, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Miss);
        assert_eq!(remote.calls() - calls, 1, "only the torn block refetches");
        assert_eq!(
            read.bytes,
            remote.data.slice(bs as usize + 10..bs as usize + 20)
        );
        settle(&cache).await;

        // And `load` on a fresh cache adopts the same shape.
        let reloaded = cache_with_block_size(dir.path(), 1 << 30, bs);
        assert_eq!(reloaded.load().await.unwrap(), 1);
        let (_, used, _) = reloaded.stats();
        assert_eq!(used, 3 * bs, "the refetched torn block is now whole");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn empty_and_zero_length_files_are_discarded_on_load() {
        let dir = tempfile::tempdir().unwrap();
        if !keeps_holes(dir.path()) {
            return;
        }
        let cache = cache(dir.path(), 1 << 30);
        // A sparse file with no data: nothing to adopt.
        let empty = dir
            .path()
            .join("files/org/logs/stream/2026/10/08/11/empty.vix");
        std::fs::create_dir_all(empty.parent().unwrap()).unwrap();
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&empty)
            .unwrap()
            .set_len(100)
            .unwrap();
        let zero = dir
            .path()
            .join("files/org/logs/stream/2026/10/08/11/zero.vix");
        std::fs::write(&zero, b"").unwrap();

        assert_eq!(cache.load().await.unwrap(), 0);
        assert_eq!(cache.stats(), (1 << 30, 0, 0));
        assert!(!empty.exists());
        assert!(!zero.exists());
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn short_last_block_adopts_with_exact_present_bytes() {
        let dir = tempfile::tempdir().unwrap();
        if !keeps_holes(dir.path()) {
            return;
        }
        // 512 blocks of gap, then a short tail block (32 KiB): the last
        // block is clipped to the object size.
        let gap = 512 * BS;
        let object_size = gap + BS / 2;
        let remote = Remote::new(object_size as usize);
        let fetch = remote.fetcher();
        {
            let cache = cache(dir.path(), 1 << 30);
            cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
            cache
                .read_through(KEY, gap..gap + 10, None, &fetch)
                .await
                .unwrap();
            settle(&cache).await;
        }
        let cache = cache(dir.path(), 1 << 30);
        assert_eq!(cache.load().await.unwrap(), 1);
        let (_, used, entries) = cache.stats();
        assert_eq!(entries, 1);
        assert_eq!(used, BS + BS / 2, "the short tail block is exact");
        let read = cache
            .read_through(KEY, gap..object_size, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Hit);
        assert_eq!(
            read.bytes,
            remote.data.slice(gap as usize..object_size as usize)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn boot_id_change_keeps_the_root() {
        let dir = tempfile::tempdir().unwrap();
        if !keeps_holes(dir.path()) {
            return;
        }
        let remote = Remote::new(200_000);
        let fetch = remote.fetcher();
        let root = dir.path().join("blocks");
        let before = {
            let cache = cache_with_boot_id(&root, 1 << 30, "boot-a");
            cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
            settle(&cache).await;
            assert!(root.join(KEY).exists());
            cache.stats()
        };
        // A volume reattached on another node (or after a node reboot) sees a
        // different kernel boot id. Hole-map reconstruction is what makes the
        // blocks trustworthy, so the root and its blocks are kept.
        let cache = cache_with_boot_id(&root, 1 << 30, "boot-b");
        assert_eq!(cache.load().await.unwrap(), 1);
        assert!(root.join(KEY).exists(), "the cached file is kept");
        assert_eq!(cache.stats(), before, "every cached block is adopted again");
        let read = cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
        assert_eq!(read.outcome, Outcome::Hit);
        assert_eq!(read.bytes, remote.data.slice(0..10));
        let marker = std::fs::read_to_string(root.join(LINEAGE_MARKER)).unwrap();
        assert!(
            marker.ends_with("boot_id=boot-b\n"),
            "the marker records the current boot for older binaries: {marker}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn marker_with_other_block_size_wipes_the_root() {
        let dir = tempfile::tempdir().unwrap();
        let remote = Remote::new(200_000);
        let fetch = remote.fetcher();
        let root = dir.path().join("blocks");
        {
            let cache = cache_with_boot_id(&root, 1 << 30, "boot-a");
            cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
            // A fill landing after the wipe would recreate the file.
            settle(&cache).await;
        }
        // A block-size change remaps every hole boundary: stale.
        let state = prepare_root(&root, BS * 4, Some("boot-a")).unwrap();
        assert!(state.recreated);
        assert!(!root.join(KEY).exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn missing_marker_wipes_the_root() {
        let dir = tempfile::tempdir().unwrap();
        let remote = Remote::new(200_000);
        let fetch = remote.fetcher();
        let root = dir.path().join("blocks");
        {
            let cache = cache_with_boot_id(&root, 1 << 30, "boot-a");
            cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
            settle(&cache).await;
        }
        std::fs::remove_file(root.join(LINEAGE_MARKER)).unwrap();
        let state = prepare_root(&root, BS, Some("boot-a")).unwrap();
        assert!(state.recreated);
        assert!(!root.join(KEY).exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unknown_boot_id_keeps_the_root() {
        let dir = tempfile::tempdir().unwrap();
        if !keeps_holes(dir.path()) {
            return;
        }
        let remote = Remote::new(200_000);
        let fetch = remote.fetcher();
        let root = dir.path().join("blocks");
        {
            let cache = cache_with_boot_id(&root, 1 << 30, "boot-a");
            cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
            settle(&cache).await;
        }
        // A platform without a boot id reuses the root like any other.
        let state = prepare_root(&root, BS, None).unwrap();
        assert!(!state.recreated, "a None boot id keeps the root");
        assert!(root.join(KEY).exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn eviction_releases_oldest_hour_first_and_unlinks() {
        let dir = tempfile::tempdir().unwrap();
        // Room for 3 blocks per bucket.
        let cache = cache(dir.path(), 3 * BS);
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        let old = "files/org/logs/stream/2026/10/08/09/old.vix";
        let mid = "files/org/logs/stream/2026/10/08/10/mid.vix";
        let new = "files/org/logs/stream/2026/10/08/11/new.vix";
        for key in [old, mid, new] {
            cache.read_through(key, 0..10, None, &fetch).await.unwrap();
        }
        settle(&cache).await;
        assert_eq!(cache.stats(), (3 * BS, 3 * BS, 3));
        // Fourth block exceeds the budget: the oldest data hour goes - the
        // writer that lands the fill runs the sweep.
        cache
            .read_through(new, BS..BS + 10, None, &fetch)
            .await
            .unwrap();
        settle(&cache).await;
        let (_, used, entries) = cache.stats();
        assert!(used <= 3 * BS, "used {used}");
        assert_eq!(entries, 2);
        assert!(cache.get_entry(old).is_none());
        assert!(cache.get_entry(mid).is_some() && cache.get_entry(new).is_some());
        wait_gone(&dir.path().join(old)).await;
        // The evicted object comes back cold.
        let read = cache.read_through(old, 0..10, None, &fetch).await.unwrap();
        assert_eq!(read.outcome, Outcome::Miss);
        assert_eq!(read.bytes, remote.data.slice(0..10));
        settle(&cache).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remove_drops_entry_and_file() {
        let dir = tempfile::tempdir().unwrap();
        if !keeps_holes(dir.path()) {
            return;
        }
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(200_000);
        let fetch = remote.fetcher();
        cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
        settle(&cache).await;
        cache.remove(KEY);
        assert_eq!(cache.stats(), (1 << 30, 0, 0));
        wait_gone(&dir.path().join(KEY)).await;
        // A removed file is gone for good: nothing rewrites it later.
        let reloaded = cache_with_boot_id(dir.path(), 1 << 30, "test-boot");
        assert_eq!(reloaded.load().await.unwrap(), 0);
        assert!(!dir.path().join(KEY).exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn nearby_missing_runs_coalesce_and_distant_ones_do_not() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        // 64 blocks; the coalescing gap is 1 MiB = 16 blocks.
        let remote = Remote::new(4 << 20);
        let fetch = remote.fetcher();
        // Present: blocks 0, 2, 4.
        for block in [0u64, 2, 4] {
            cache
                .read_through(KEY, block * BS..block * BS + 1, None, &fetch)
                .await
                .unwrap();
        }
        settle(&cache).await;
        let calls = remote.calls();
        // Blocks 0..6 -> missing {1}, {3}, {5}, one block apart: one span
        // 1..6 re-fetching 2 and 4.
        let read = cache
            .read_through(KEY, 0..6 * BS, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Partial);
        assert_eq!(remote.calls() - calls, 1);
        assert_eq!(read.remote_bytes, 5 * BS);
        assert_eq!(read.bytes, remote.data.slice(0..6 * BS as usize));
        settle(&cache).await;
        assert_eq!(
            cache.stats().1,
            6 * BS,
            "re-fetched blocks are not double counted"
        );

        // Missing {30} and {50} are 19 blocks apart: two GETs.
        let calls = remote.calls();
        let reads = cache
            .read_through_many(
                KEY,
                &[50 * BS + 5..50 * BS + 15, 30 * BS..30 * BS + 10],
                None,
                &fetch,
            )
            .await
            .unwrap();
        assert_eq!(reads.outcome, Outcome::Miss);
        assert_eq!(remote.calls() - calls, 2);
        assert_eq!(reads.remote_bytes, 2 * BS);
        assert_eq!(reads.bytes.len(), 2, "results follow request order");
        assert_eq!(
            reads.bytes[0],
            remote
                .data
                .slice(50 * BS as usize + 5..50 * BS as usize + 15)
        );
        assert_eq!(
            reads.bytes[1],
            remote.data.slice(30 * BS as usize..30 * BS as usize + 10)
        );
        settle(&cache).await;
        assert_eq!(cache.stats().1, 8 * BS);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn many_ranges_sharing_a_block_fetch_it_once() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        // Cold object: four ranges inside block 2, plus a range straddling
        // blocks 7 and 8 and an empty range.
        let ranges = [
            2 * BS + 10..2 * BS + 20,
            2 * BS + 30..2 * BS + 40,
            8 * BS - 100..8 * BS + 100,
            2 * BS + 5..2 * BS + 500,
            2 * BS..2 * BS,
        ];
        let reads = cache
            .read_through_many(KEY, &ranges, None, &fetch)
            .await
            .unwrap();
        assert_eq!(reads.outcome, Outcome::Miss);
        // Cold fetch of block 2 (learns the size), then one span for 7..9
        // (gap from 3 to 7 is within the coalescing distance only if there
        // were a missing run in between; here it is a single run).
        assert_eq!(remote.calls(), 2);
        assert_eq!(reads.remote_bytes, 3 * BS);
        for (range, bytes) in ranges.iter().zip(&reads.bytes) {
            assert_eq!(
                *bytes,
                remote.data.slice(range.start as usize..range.end as usize)
            );
        }
        settle(&cache).await;
        assert_eq!(cache.stats().1, 3 * BS);

        // Everything present now: a second call is a pure hit.
        let calls = remote.calls();
        let reads = cache
            .read_through_many(KEY, &ranges, None, &fetch)
            .await
            .unwrap();
        assert_eq!(reads.outcome, Outcome::Hit);
        assert_eq!(remote.calls(), calls);
        assert_eq!(reads.remote_bytes, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_miss_ranges_are_served_zero_copy_from_the_fills() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        // Cold object, three non-empty ranges inside blocks 1 and 2 plus an
        // empty one. Deterministically, the cold probe fetches run 1..2 and
        // the missing-run pass fetches 2..3, so every non-empty range lies
        // wholly inside one fill run.
        let ranges = [
            BS + 10..BS + 100,
            2 * BS + 30..2 * BS + 60,
            BS + 500..BS + 600,
            2 * BS..2 * BS,
        ];
        // The exact fills the flow above builds: prove they leave no range
        // for the file — the read touches no disk for this request.
        let plans = plan_ranges(
            &ranges,
            &[
                (1..2, remote.data.slice(BS as usize..2 * BS as usize)),
                (2..3, remote.data.slice(2 * BS as usize..3 * BS as usize)),
            ],
            BS,
            remote.data.len() as u64,
        );
        assert_eq!(plans.len(), ranges.len());
        assert!(
            plans.iter().all(|plan| plan.unserved().is_none()),
            "no file path for covered ranges"
        );

        let reads = cache
            .read_through_many(KEY, &ranges, None, &fetch)
            .await
            .unwrap();
        assert_eq!(reads.outcome, Outcome::Miss);
        assert_eq!(reads.remote_bytes, 2 * BS);
        assert_eq!(reads.bytes.len(), ranges.len());
        for (range, bytes) in ranges.iter().zip(&reads.bytes) {
            assert_eq!(
                *bytes,
                remote.data.slice(range.start as usize..range.end as usize)
            );
            if range.is_empty() {
                continue;
            }
            // Pointer identity: the served bytes point into the fetched
            // buffer. `Remote::data` is one live Vec-backed allocation and a
            // pread would land in a fresh one, so this proves the range was
            // served from the fill, not read back from the file.
            let offset = bytes.as_ptr() as usize - remote.data.as_ptr() as usize;
            assert!(
                offset < remote.data.len(),
                "served bytes must point into the fetched fill"
            );
        }
        // The write-behind fill still puts the fetched blocks in the file.
        settle(&cache).await;
        let file = std::fs::File::open(dir.path().join(KEY)).unwrap();
        let buf = crate::cache::file_data::pread_vec(&file, BS, 2 * BS as usize).unwrap();
        assert_eq!(&buf[..], &remote.data[BS as usize..3 * BS as usize]);
        assert_eq!(cache.stats().1, 2 * BS);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn partial_range_straddling_present_block_and_fill_is_stitched() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new((4 * BS) as usize);
        let fetch = remote.fetcher();
        // Warm block 0 alone and let its fill land.
        cache.read_through(KEY, 0..10, None, &fetch).await.unwrap();
        settle(&cache).await;
        // This range straddles the present block 0 and the missing block 1:
        // no single fill run covers it, so it is stitched from one pread of
        // block 0's bytes and the fetched run, in memory.
        let range = 10..BS + 10;
        let read = cache
            .read_through(KEY, range.clone(), None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Partial);
        assert_eq!(read.remote_bytes, BS);
        assert_eq!(
            read.bytes,
            remote.data.slice(range.start as usize..range.end as usize)
        );
        // Once the fill landed the same range is one pread.
        settle(&cache).await;
        let calls = remote.calls();
        let read = cache
            .read_through(KEY, range.clone(), None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Hit);
        assert_eq!(remote.calls(), calls);
        assert_eq!(
            read.bytes,
            remote.data.slice(range.start as usize..range.end as usize)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_io_failure_re_fetches_only_unserved_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(4 << 20);
        let fetch = remote.fetcher();
        // Warm block 2 so the request below mixes a present-block range
        // with fill-covered ones.
        cache
            .read_through(KEY, 2 * BS + 30..2 * BS + 60, None, &fetch)
            .await
            .unwrap();
        settle(&cache).await;
        let calls = remote.calls();
        // Break the cache file: the entry's path becomes a directory, so the
        // pread fails and the fallback serves from the remote (the queued
        // fill fails on it too and drops the entry, no retry).
        std::fs::remove_file(dir.path().join(KEY)).unwrap();
        std::fs::create_dir(dir.path().join(KEY)).unwrap();

        // Block 1 and block 30 are missing and 28 blocks apart, so they are
        // two fill runs (no coalescing). The block-2 range touches a present
        // block inside neither run: it is the only pread-shaped range, and
        // the fallback must re-fetch exactly it.
        let ranges = [
            BS + 10..BS + 100,
            2 * BS + 30..2 * BS + 60,
            30 * BS + 5..30 * BS + 25,
        ];
        let reads = cache
            .read_through_many(KEY, &ranges, None, &fetch)
            .await
            .unwrap();
        assert_eq!(reads.outcome, Outcome::Miss);
        // Two fills plus exactly one fallback fetch for the unserved range.
        assert_eq!(remote.calls() - calls, 3);
        assert_eq!(reads.remote_bytes, 2 * BS + 30);
        for (range, bytes) in ranges.iter().zip(&reads.bytes) {
            assert_eq!(
                *bytes,
                remote.data.slice(range.start as usize..range.end as usize)
            );
        }
        assert_eq!(reads.object_size, 4 << 20);
        settle(&cache).await;
        assert!(
            cache.get_entry(KEY).is_none(),
            "the broken entry is dropped"
        );
    }

    /// The piece plan, on fixed fills: fills blocks 1, 2 and 21 of a 32-block
    /// object, everything else counts as present.
    #[test]
    fn plan_ranges_slices_fills_preads_present_blocks_and_stitches_mixes() {
        let remote = Remote::new((32 * BS) as usize);
        let size = remote.data.len() as u64;
        let slice = |blocks: Range<u64>| {
            remote
                .data
                .slice((blocks.start * BS) as usize..(blocks.end * BS) as usize)
        };
        // Deliberately unsorted: the plan sorts the runs itself.
        let fills = [
            (21..22, slice(21..22)),
            (1..2, slice(1..2)),
            (2..3, slice(2..3)),
        ];
        let ranges = [
            BS + 10..BS + 100,      // inside run 1..2
            2 * BS..2 * BS,         // empty
            BS + 500..2 * BS + 500, // spans the adjacent runs 1..2 and 2..3
            5 * BS..5 * BS + 10,    // present blocks only
            10..BS + 10,            // present block 0 then run 1..2
            2 * BS + 10..22 * BS,   // run 2..3, present 3..21, run 21..22
        ];
        let plans = plan_ranges(&ranges, &fills, BS, size);
        assert_eq!(plans.len(), ranges.len());
        let expect =
            |range: &Range<u64>| remote.data.slice(range.start as usize..range.end as usize);
        let inside_remote = |bytes: &Bytes| {
            // A copied buffer may sit below the remote's allocation: wrap
            // instead of panicking, a wrapped offset is simply out of range.
            let offset = (bytes.as_ptr() as usize).wrapping_sub(remote.data.as_ptr() as usize);
            offset < remote.data.len()
        };

        let Plan::Ready(bytes) = &plans[0] else {
            panic!("inside one run is ready")
        };
        assert_eq!(*bytes, expect(&ranges[0]));
        assert!(inside_remote(bytes), "zero copy out of the run");

        let Plan::Ready(bytes) = &plans[1] else {
            panic!("empty is ready")
        };
        assert!(bytes.is_empty());

        let Plan::Ready(bytes) = &plans[2] else {
            panic!("two adjacent runs are copied into one buffer")
        };
        assert_eq!(*bytes, expect(&ranges[2]));
        assert!(!inside_remote(bytes), "one copy, no file");

        assert!(
            matches!(&plans[3], Plan::Disk(range) if *range == ranges[3]),
            "present blocks only: one pread"
        );

        let Plan::Stitch { range, pieces } = &plans[4] else {
            panic!("present then fill is stitched")
        };
        assert_eq!(*range, ranges[4]);
        assert_eq!(pieces.len(), 2);
        assert!(matches!(&pieces[0], Piece::Disk(r) if *r == (10..BS)));
        assert!(
            matches!(&pieces[1], Piece::Fill(b) if *b == remote.data.slice(BS as usize..BS as usize + 10))
        );

        let Plan::Stitch { range, pieces } = &plans[5] else {
            panic!("fill, present, fill is stitched")
        };
        assert_eq!(*range, ranges[5]);
        assert_eq!(pieces.len(), 3);
        assert!(
            matches!(&pieces[0], Piece::Fill(b) if *b == remote.data.slice(2 * BS as usize + 10..3 * BS as usize))
        );
        assert!(matches!(&pieces[1], Piece::Disk(r) if *r == (3 * BS..21 * BS)));
        assert!(
            matches!(&pieces[2], Piece::Fill(b) if *b == remote.data.slice(21 * BS as usize..22 * BS as usize))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn straddle_of_present_block_and_unlanded_fill_is_assembled_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        // The budget admits the first fill (two blocks) and not the second
        // (three blocks), so the second read's fill never reaches the file:
        // had the read pread its bytes back it would have read a hole.
        let cache = cache_with_fill_budget(dir.path(), 1 << 30, 2 * BS);
        let remote = Remote::new((8 * BS) as usize);
        let fetch = remote.fetcher();
        cache
            .read_through(KEY, 0..2 * BS, None, &fetch)
            .await
            .unwrap();
        settle(&cache).await;
        assert_eq!(cache.stats().1, 2 * BS);

        let dropped = metrics::QUERY_DISK_BLOCK_CACHE_FILLS_TOTAL
            .with_label_values(&["dropped"])
            .get();
        let range = BS + 10..5 * BS - 10;
        let read = cache
            .read_through(KEY, range.clone(), None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Partial);
        assert_eq!(read.remote_bytes, 3 * BS);
        assert_eq!(
            read.bytes,
            remote.data.slice(range.start as usize..range.end as usize)
        );
        assert_eq!(cache.pending_fill_bytes(), 0, "nothing was queued");
        assert!(
            metrics::QUERY_DISK_BLOCK_CACHE_FILLS_TOTAL
                .with_label_values(&["dropped"])
                .get()
                > dropped
        );
        // The file still has a hole where the dropped fill would have gone,
        // so the bytes above could only have come from memory.
        let file = std::fs::File::open(dir.path().join(KEY)).unwrap();
        let hole = crate::cache::file_data::pread_vec(&file, 2 * BS, BS as usize).unwrap();
        assert!(
            hole.iter().all(|&b| b == 0),
            "the dropped fill never landed"
        );
        assert_eq!(cache.stats().1, 2 * BS, "dropped blocks are not accounted");
        // Blocks 2..5 stay absent: the same range fetches them again.
        let calls = remote.calls();
        let read = cache
            .read_through(KEY, range.clone(), None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Partial);
        assert_eq!(remote.calls(), calls + 1);
        assert_eq!(
            read.bytes,
            remote.data.slice(range.start as usize..range.end as usize)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn adjacent_fill_runs_on_a_cold_object_are_stitched_without_the_file() {
        let dir = tempfile::tempdir().unwrap();
        // No fill is ever admitted, so no cache file ever exists: a read
        // that touched the file would fall back and cost a third GET.
        let cache = cache_with_fill_budget(dir.path(), 1 << 30, 1);
        let remote = Remote::new((4 * BS) as usize);
        let fetch = remote.fetcher();
        // The cold run covers the lowest range (block 0); the second range
        // runs past it into the missing-run fetch 1..3, so it spans two
        // adjacent fill runs.
        let ranges = [0..10, BS - 5..2 * BS + 5];
        let reads = cache
            .read_through_many(KEY, &ranges, None, &fetch)
            .await
            .unwrap();
        assert_eq!(reads.outcome, Outcome::Miss);
        assert_eq!(remote.calls(), 2, "two fills, no fallback");
        assert_eq!(reads.remote_bytes, 3 * BS);
        for (range, bytes) in ranges.iter().zip(&reads.bytes) {
            assert_eq!(
                *bytes,
                remote.data.slice(range.start as usize..range.end as usize)
            );
        }
        assert_eq!(cache.pending_fill_bytes(), 0);
        assert!(
            !dir.path().join(KEY).exists(),
            "a dropped fill creates no file"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_through_many_sized_skips_cold_serial_probe_and_serves_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache_with_fill_budget(dir.path(), 1 << 30, 1 << 20);
        let remote = Remote::new((4 * BS) as usize);
        let fetch = remote.fetcher();
        let ranges = [10..42, 2 * BS + 16..2 * BS + 48];
        let reads = cache
            .read_through_many_sized(KEY, &ranges, Some(4 * BS), None, None, &fetch)
            .await
            .unwrap();
        assert_eq!(reads.outcome, Outcome::Miss);
        assert_eq!(reads.object_size, 4 * BS);
        assert_eq!(reads.remote_bytes, 3 * BS);
        assert_eq!(remote.calls(), 1);
        for (range, bytes) in ranges.iter().zip(&reads.bytes) {
            assert_eq!(
                *bytes,
                remote.data.slice(range.start as usize..range.end as usize)
            );
        }
        while cache.pending_fill_bytes() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let warm = cache
            .read_through_many_sized(KEY, &ranges, Some(4 * BS), None, None, &fetch)
            .await
            .unwrap();
        assert_eq!(warm.outcome, Outcome::Hit);
        assert_eq!(warm.remote_bytes, 0);
        assert_eq!(remote.calls(), 1);
        assert_eq!(warm.bytes, reads.bytes);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_through_many_sized_distant_cold_ranges_and_error_leaves_no_ghost() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache_with_fill_budget(dir.path(), 1 << 30, 1 << 20);
        let far_block = COALESCE_GAP_BYTES.div_ceil(BS) + 2;
        let total = (far_block + 2) * BS;
        let remote = Remote::new(total as usize);
        let fetch = remote.fetcher();
        let ranges = [10..42, far_block * BS + 16..far_block * BS + 48];
        let reads = cache
            .read_through_many_sized(KEY, &ranges, Some(total), None, None, &fetch)
            .await
            .unwrap();
        assert_eq!(reads.outcome, Outcome::Miss);
        assert_eq!(reads.remote_bytes, 2 * BS);
        assert_eq!(remote.calls(), 2);
        for (range, bytes) in ranges.iter().zip(&reads.bytes) {
            assert_eq!(
                *bytes,
                remote.data.slice(range.start as usize..range.end as usize)
            );
        }

        let failing_fetch = |_range: Range<u64>| -> FetchFuture {
            Box::pin(async {
                Err(object_store::Error::NotFound {
                    path: "missing.bf".into(),
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "gone",
                    )),
                })
            })
        };
        let err = cache
            .read_through_many_sized(
                "missing.bf",
                &[0..32],
                Some(4 * BS),
                None,
                None,
                &failing_fetch,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, object_store::Error::NotFound { .. }));
        assert!(
            cache.get_entry("missing.bf").is_none(),
            "failed cold sized fetch must not leave a ghost entry"
        );

        let remote2 = Remote::new((4 * BS) as usize);
        let fetch2 = remote2.fetcher();
        let tight = cache
            .read_through_many_sized(
                "sparse.bf",
                &[10..42, 2 * BS + 16..2 * BS + 48],
                Some(4 * BS),
                Some(0),
                None,
                &fetch2,
            )
            .await
            .unwrap();
        assert_eq!(tight.remote_bytes, 2 * BS);
        assert_eq!(remote2.calls(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fill_over_the_queue_budget_is_dropped_and_the_read_still_served() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache_with_fill_budget(dir.path(), 1 << 30, BS / 2);
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        // Other tests in this process drop fills too: compare as deltas.
        let dropped = metrics::QUERY_DISK_BLOCK_CACHE_FILLS_TOTAL
            .with_label_values(&["dropped"])
            .get();
        let dropped_bytes = metrics::QUERY_DISK_BLOCK_CACHE_FILL_BYTES_TOTAL
            .with_label_values(&["dropped"])
            .get();

        let read = cache
            .read_through(KEY, 100..1000, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Miss);
        assert_eq!(read.bytes, remote.data.slice(100..1000));
        assert_eq!(read.remote_bytes, BS);
        assert_eq!(
            cache.pending_fill_bytes(),
            0,
            "a dropped fill is never queued"
        );
        assert!(
            metrics::QUERY_DISK_BLOCK_CACHE_FILLS_TOTAL
                .with_label_values(&["dropped"])
                .get()
                >= dropped + 1
        );
        assert!(
            metrics::QUERY_DISK_BLOCK_CACHE_FILL_BYTES_TOTAL
                .with_label_values(&["dropped"])
                .get()
                >= dropped_bytes + BS
        );
        // The entry exists but owns nothing: no bit, no bytes, no file.
        let entry = cache.get_entry(KEY).expect("the cold entry is indexed");
        assert!(!is_set(&entry.state.lock().bits, 0));
        assert_eq!(cache.stats(), (1 << 30, 0, 1));
        assert!(!dir.path().join(KEY).exists());
        // So the same range is a miss again.
        let read = cache
            .read_through(KEY, 100..1000, None, &fetch)
            .await
            .unwrap();
        assert_eq!(read.outcome, Outcome::Miss);
        assert_eq!(read.bytes, remote.data.slice(100..1000));
        assert_eq!(remote.calls(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retire_after_completed_fill_clears_state_and_releases_exact_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(1 << 20);
        cache
            .read_through(KEY, 0..10, None, &remote.fetcher())
            .await
            .unwrap();
        settle(&cache).await;
        let entry = cache.get_entry(KEY).unwrap();
        assert_eq!(cache.stats(), (1 << 30, BS, 1));
        assert!(is_set(&entry.state.lock().bits, 0));
        cache.remove(KEY);
        assert_eq!(cache.stats(), (1 << 30, 0, 0));
        {
            let state = entry.state.lock();
            assert!(state.evicted);
            assert_eq!(state.present_bytes, 0);
            assert!(state.bits.iter().all(|word| *word == 0));
        }
        assert_eq!(entry.mark_present(0..1), 0);
        let wanted = 0..1;
        assert_eq!(
            entry.missing_runs(std::slice::from_ref(&wanted), &[], None),
            vec![0..1]
        );
        wait_gone(&dir.path().join(KEY)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fill_racing_a_remove_leaves_no_bit_and_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let cache = cache(dir.path(), 1 << 30);
        let remote = Remote::new(1 << 20);
        let fetch = remote.fetcher();
        // Several rounds to land on different interleavings: the remove may
        // precede the writer's eviction check (fill skipped), split its
        // write from its accounting (bit refused, orphan unlinked) or follow
        // it (plain remove).
        for round in 0..16 {
            let key = format!("files/org/logs/stream/2026/10/08/11/race-{round}.vix");
            cache.read_through(&key, 0..10, None, &fetch).await.unwrap();
            let entry = cache.get_entry(&key).expect("indexed by the read");
            cache.remove(&key);
            settle(&cache).await;
            assert!(cache.get_entry(&key).is_none());
            let state = entry.state.lock();
            assert!(
                !is_set(&state.bits, 0),
                "round {round}: no bit after remove"
            );
            assert_eq!(state.present_bytes, 0);
            drop(state);
            wait_gone(&dir.path().join(&key)).await;
        }
        assert_eq!(cache.stats(), (1 << 30, 0, 0));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn block_cache_direct_io_roundtrip_and_zero_page_cache_residency() {
        let dir = std::env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .filter(|p| p.is_dir())
            .or_else(|| {
                let p = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target");
                p.is_dir().then_some(p)
            })
            .map(|p| tempfile::tempdir_in(p).unwrap())
            .unwrap_or_else(|| tempfile::tempdir().unwrap());
        let bs: u64 = 64 * 1024;
        let object_size: u64 = 4 * bs + 777;
        let remote = Remote::new(object_size as usize);
        let fetch = remote.fetcher();
        let cache = BlockCache::new_with_direct_io(
            dir.path().to_path_buf(),
            bs,
            1 << 30,
            bs,
            "lru",
            1,
            1 << 20,
            true,
        );

        let ranges = [
            0..bs,
            2 * bs + 13..2 * bs + 9_000,
            4 * bs..object_size,
        ];
        let miss = cache
            .read_through_many(KEY, &ranges, None, &fetch)
            .await
            .unwrap();
        assert_eq!(miss.outcome, Outcome::Miss);
        for (r, b) in ranges.iter().zip(&miss.bytes) {
            assert_eq!(*b, remote.data.slice(r.start as usize..r.end as usize));
        }
        settle(&cache).await;

        let calls_before = remote.calls();
        let hit = cache
            .read_through_many(KEY, &ranges, None, &fetch)
            .await
            .unwrap();
        assert_eq!(hit.outcome, Outcome::Hit);
        assert_eq!(remote.calls(), calls_before);
        for (r, b) in ranges.iter().zip(&hit.bytes) {
            assert_eq!(*b, remote.data.slice(r.start as usize..r.end as usize));
        }
        let single_hit = cache
            .read_through(KEY, 4 * bs + 100..object_size, None, &fetch)
            .await
            .unwrap();
        assert_eq!(single_hit.outcome, Outcome::Hit);
        assert_eq!(
            single_hit.bytes,
            remote
                .data
                .slice((4 * bs + 100) as usize..object_size as usize)
        );

        let path = dir.path().join(KEY);
        let cached_fd = crate::cache::file_data::uring_io::open_cached(&path, true).unwrap();
        let is_direct =
            cached_fd.mode() == crate::cache::file_data::uring_io::PageCacheMode::DirectIo;
        drop(cached_fd);
        crate::cache::file_data::uring_io::invalidate_fd(&path);

        if is_direct {
            let resident_pages =
                crate::cache::file_data::uring_io::resident_page_count(
                    &path,
                    object_size as usize,
                );
            assert_eq!(
                resident_pages, 0,
                "BlockCache O_DIRECT write + read must leave 0 OS page-cache pages resident (got {resident_pages})"
            );
        }

        let expected_used = cache.stats().1;
        assert_eq!(expected_used, 3 * bs + 777);
        let reloaded = BlockCache::new_with_direct_io(
            dir.path().to_path_buf(),
            bs,
            1 << 30,
            bs,
            "lru",
            1,
            1 << 20,
            true,
        );
        assert_eq!(reloaded.load().await.unwrap(), 1);
        assert_eq!(reloaded.stats().1, expected_used);
    }

    #[tokio::test]
    async fn concurrent_cold_miss_singleflight_deduplicates_remote_gets() {
        let dir = tempfile::tempdir().unwrap();
        let bs: u64 = 4096;
        let object_size = 8 * bs;
        let cache = BlockCache::new_with_direct_io(
            dir.path().to_path_buf(),
            bs,
            1 << 20,
            bs,
            "lru",
            2,
            1 << 20,
            false,
        );
        let remote = Remote::new(object_size as usize);
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let cache = Arc::clone(&cache);
            let remote = remote.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let fetch = move |r: Range<u64>| -> FetchFuture {
                    let inner = remote.fetcher()(r);
                    Box::pin(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                        inner.await
                    })
                };
                barrier.wait().await;
                cache
                    .read_through_many_sized(
                        "files/o/logs/s/2026/01/01/00/sf.vix",
                        &[100..2000, (4 * bs + 50)..(5 * bs - 50)],
                        Some(object_size),
                        Some(0),
                        None,
                        &fetch,
                    )
                    .await
                    .unwrap()
            }));
        }
        for h in handles {
            let res = h.await.unwrap();
            assert_eq!(res.bytes[0], remote.data.slice(100..2000));
            assert_eq!(
                res.bytes[1],
                remote.data.slice((4 * bs + 50) as usize..(5 * bs - 50) as usize)
            );
        }
        assert_eq!(
            remote.calls.load(Ordering::Relaxed),
            2,
            "8 concurrent cold readers requesting 2 distant blocks must issue exactly 2 remote GETs"
        );
    }

    #[tokio::test]
    async fn singleflight_leader_cancellation_wakes_waiter_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let bs: u64 = 4096;
        let object_size = 4 * bs;
        let cache = BlockCache::new_with_direct_io(
            dir.path().to_path_buf(),
            bs,
            1 << 20,
            bs,
            "lru",
            1,
            1 << 20,
            false,
        );
        let remote = Remote::new(object_size as usize);
        let leader_entered = Arc::new(tokio::sync::Notify::new());
        let never_release = Arc::new(tokio::sync::Notify::new());

        let c1 = Arc::clone(&cache);
        let le = Arc::clone(&leader_entered);
        let nr = Arc::clone(&never_release);
        let leader_task = tokio::spawn(async move {
            let fetch = move |_r: Range<u64>| -> FetchFuture {
                let le = Arc::clone(&le);
                let nr = Arc::clone(&nr);
                Box::pin(async move {
                    le.notify_one();
                    nr.notified().await;
                    unreachable!()
                })
            };
            let _ = c1
                .read_through_many_sized(
                    "files/o/logs/s/2026/01/01/00/cancel.vix",
                    &[0..1000],
                    Some(object_size),
                    Some(0),
                    None,
                    &fetch,
                )
                .await;
        });
        leader_entered.notified().await;

        let c2 = Arc::clone(&cache);
        let r2 = remote.clone();
        let waiter_task = tokio::spawn(async move {
            let fetch = r2.fetcher();
            c2.read_through_many_sized(
                "files/o/logs/s/2026/01/01/00/cancel.vix",
                &[0..1000],
                Some(object_size),
                Some(0),
                None,
                &fetch,
            )
            .await
            .unwrap()
        });
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        leader_task.abort();
        let res = tokio::time::timeout(std::time::Duration::from_secs(5), waiter_task)
            .await
            .expect("waiter must not hang after leader cancellation")
            .unwrap();
        assert_eq!(res.bytes[0], remote.data.slice(0..1000));
    }

    #[tokio::test]
    async fn singleflight_does_not_coalesce_across_inflight_block() {
        let dir = tempfile::tempdir().unwrap();
        let bs: u64 = 4096;
        let object_size = 4 * bs;
        let cache = BlockCache::new_with_direct_io(
            dir.path().to_path_buf(),
            bs,
            1 << 20,
            bs,
            "lru",
            1,
            1 << 20,
            false,
        );
        let remote = Remote::new(object_size as usize);
        let leader_entered = Arc::new(tokio::sync::Notify::new());
        let release_leader = Arc::new(tokio::sync::Notify::new());

        let c1 = Arc::clone(&cache);
        let r1 = remote.clone();
        let le = Arc::clone(&leader_entered);
        let rl = Arc::clone(&release_leader);
        let t1 = tokio::spawn(async move {
            let fetch = move |r: Range<u64>| -> FetchFuture {
                let inner = r1.fetcher()(r);
                let le = Arc::clone(&le);
                let rl = Arc::clone(&rl);
                Box::pin(async move {
                    le.notify_one();
                    rl.notified().await;
                    inner.await
                })
            };
            c1.read_through_many_sized(
                "files/o/logs/s/2026/01/01/00/gap.vix",
                &[bs..(2 * bs)],
                Some(object_size),
                Some(2 * bs),
                None,
                &fetch,
            )
            .await
            .unwrap()
        });
        leader_entered.notified().await;

        let c2 = Arc::clone(&cache);
        let r2 = remote.clone();
        let t2 = tokio::spawn(async move {
            let fetch = r2.fetcher();
            c2.read_through_many_sized(
                "files/o/logs/s/2026/01/01/00/gap.vix",
                &[0..(3 * bs)],
                Some(object_size),
                Some(2 * bs),
                None,
                &fetch,
            )
            .await
            .unwrap()
        });
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        release_leader.notify_one();

        let res1 = t1.await.unwrap();
        let res2 = t2.await.unwrap();
        assert_eq!(res1.bytes[0], remote.data.slice(bs as usize..(2 * bs) as usize));
        assert_eq!(res2.bytes[0], remote.data.slice(0..(3 * bs) as usize));
        assert_eq!(
            remote.calls.load(Ordering::Relaxed),
            3,
            "block 1 must not be re-fetched when coalescing blocks 0 and 2 around inflight block 1"
        );
    }

    #[tokio::test]
    async fn cancelled_cold_sized_read_leaves_no_ghost_entry() {
        let dir = tempfile::tempdir().unwrap();
        let bs: u64 = 4096;
        let object_size = 4 * bs;
        let cache = BlockCache::new_with_direct_io(
            dir.path().to_path_buf(),
            bs,
            1 << 20,
            bs,
            "lru",
            1,
            1 << 20,
            false,
        );
        let entered = Arc::new(tokio::sync::Notify::new());
        let never = Arc::new(tokio::sync::Notify::new());
        let c1 = Arc::clone(&cache);
        let en = Arc::clone(&entered);
        let nv = Arc::clone(&never);
        let key = "files/o/logs/s/2026/01/01/00/cancel-ghost.vix";
        let task = tokio::spawn(async move {
            let fetch = move |_r: Range<u64>| -> FetchFuture {
                let en = Arc::clone(&en);
                let nv = Arc::clone(&nv);
                Box::pin(async move {
                    en.notify_one();
                    nv.notified().await;
                    unreachable!()
                })
            };
            let _ = c1
                .read_through_many_sized(key, &[0..1000], Some(object_size), Some(0), None, &fetch)
                .await;
        });
        entered.notified().await;
        assert!(
            cache.object_size(key).is_none(),
            "provisional unvalidated entry must not expose object_size()"
        );
        task.abort();
        let _ = task.await;
        assert!(
            cache.get_entry(key).is_none(),
            "cancelling a cold sized read must drop its provisional entry"
        );
        assert_eq!(cache.stats().2, 0, "file count must return to 0 after cancel");
    }

    #[tokio::test]
    async fn provisional_stale_size_hint_does_not_poison_concurrent_unsized_reader() {
        let dir = tempfile::tempdir().unwrap();
        let bs: u64 = 4096;
        let real_size = 4 * bs;
        let stale_hint = 2 * bs;
        let cache = BlockCache::new_with_direct_io(
            dir.path().to_path_buf(),
            bs,
            1 << 20,
            bs,
            "lru",
            1,
            1 << 20,
            false,
        );
        let remote = Remote::new(real_size as usize);
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let key = "files/o/logs/s/2026/01/01/00/stale-hint.vix";

        let c1 = Arc::clone(&cache);
        let r1 = remote.clone();
        let en = Arc::clone(&entered);
        let rel = Arc::clone(&release);
        let first_call = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let t1 = tokio::spawn(async move {
            let fetch = move |r: Range<u64>| -> FetchFuture {
                let inner = r1.fetcher()(r);
                let en = Arc::clone(&en);
                let rel = Arc::clone(&rel);
                let pause = first_call.swap(false, Ordering::AcqRel);
                Box::pin(async move {
                    if pause {
                        en.notify_one();
                        rel.notified().await;
                    }
                    inner.await
                })
            };
            c1.read_through_many_sized(key, &[0..1000], Some(stale_hint), Some(0), None, &fetch)
                .await
                .unwrap()
        });
        entered.notified().await;

        // Reader B performs an unsized read BEYOND the stale provisional hint while t1 is paused.
        let fetch2 = remote.fetcher();
        let res_b = cache
            .read_through_many(key, &[(2 * bs + 100)..(3 * bs + 100)], None, &fetch2)
            .await
            .expect("unsized read past stale provisional hint must probe remote and succeed");
        assert_eq!(res_b.object_size, real_size);
        assert_eq!(
            res_b.bytes[0],
            remote.data.slice((2 * bs + 100) as usize..(3 * bs + 100) as usize)
        );

        release.notify_one();
        let res_a = tokio::time::timeout(std::time::Duration::from_secs(5), t1)
            .await
            .expect("t1 retry after stale provisional size mismatch must not hang")
            .unwrap();
        assert_eq!(res_a.object_size, real_size);
        assert_eq!(res_a.bytes[0], remote.data.slice(0..1000));
        assert_eq!(cache.object_size(key), Some(real_size));
    }
}
