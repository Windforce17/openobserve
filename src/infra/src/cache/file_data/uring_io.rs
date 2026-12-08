// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! High-queue-depth local disk range reader: bounded LRU file-descriptor cache
//! + Linux `io_uring` batched reads (`IORING_OP_READ`, QD up to 128 per submit).
//!
//! Eliminates two major local-cache bottlenecks in `block.rs`:
//! 1. Per-read `open(2)` + `close(2)` VFS path resolution & dentry lock contention.
//! 2. QD=1 synchronous `pread(2)` loops that starve 16,000-IOPS gp3 EBS and NVMe SSDs.
//!
//! Safety & compatibility:
//! - Cached FDs are explicitly invalidated on `unlink_later` before `remove_file`,
//!   preserving `block.rs`'s eviction invariant (a successor's recreated file never
//!   inherits a stale descriptor, and unlinked inodes free space promptly).
//! - If `io_uring_setup` is unavailable or blocked by container seccomp, each thread
//!   transparently falls back to `pread` over the cached FD without error.

use std::{
    fs::File,
    io,
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock},
};

use hashlink::LruCache;
use parking_lot::Mutex;

const FD_POOL_CAPACITY: usize = 4_096;
const FD_POOL_SHARDS: usize = 16;

struct FdPool {
    shards: Vec<Mutex<LruCache<PathBuf, Arc<File>>>>,
}

impl FdPool {
    fn new() -> Self {
        let per_shard = (FD_POOL_CAPACITY / FD_POOL_SHARDS).max(16);
        Self {
            shards: (0..FD_POOL_SHARDS)
                .map(|_| Mutex::new(LruCache::new(per_shard)))
                .collect(),
        }
    }

    fn shard_idx(path: &Path) -> usize {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        path.hash(&mut h);
        (h.finish() as usize) % FD_POOL_SHARDS
    }

    fn get_or_open(&self, path: &Path) -> io::Result<Arc<File>> {
        let idx = Self::shard_idx(path);
        {
            let mut lru = self.shards[idx].lock();
            if let Some(f) = lru.get(path).cloned() {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if f.metadata().is_ok_and(|m| m.nlink() > 0) {
                        return Ok(f);
                    }
                    lru.remove(path);
                }
                #[cfg(not(unix))]
                return Ok(f);
            }
        }
        let file = Arc::new(File::open(path)?);
        let mut lru = self.shards[idx].lock();
        lru.insert(path.to_path_buf(), Arc::clone(&file));
        Ok(file)
    }

    fn invalidate(&self, path: &Path) {
        let idx = Self::shard_idx(path);
        self.shards[idx].lock().remove(path);
    }
}

static FD_POOL: LazyLock<FdPool> = LazyLock::new(FdPool::new);

/// Drop any cached descriptor for `path` (called when evicting/unlinking a block-cache file).
pub(crate) fn invalidate_fd(path: &Path) {
    FD_POOL.invalidate(path);
}

/// Open `path` through the bounded LRU FD cache.
pub(crate) fn open_cached(path: &Path) -> io::Result<Arc<File>> {
    FD_POOL.get_or_open(path)
}

/// Read many `(offset..end)` ranges from `file` in parallel using Linux `io_uring`
/// when available (and `ranges.len() >= 2`), falling back cleanly to `pread` otherwise.
pub(crate) fn read_ranges_batched(file: &File, ranges: &[Range<u64>]) -> io::Result<Vec<Vec<u8>>> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    #[cfg(target_os = "linux")]
    if ranges.len() >= 2 {
        if let Some(res) = try_read_ranges_io_uring(file, ranges) {
            return res;
        }
    }
    read_ranges_pread(file, ranges)
}

fn read_ranges_pread(file: &File, ranges: &[Range<u64>]) -> io::Result<Vec<Vec<u8>>> {
    let mut out = Vec::with_capacity(ranges.len());
    for r in ranges {
        let len = usize::try_from(r.end - r.start)
            .map_err(|_| io::Error::other("range exceeds address space"))?;
        out.push(super::pread_vec(file, r.start, len)?);
    }
    Ok(out)
}

#[cfg(target_os = "linux")]
fn try_read_ranges_io_uring(file: &File, ranges: &[Range<u64>]) -> Option<io::Result<Vec<Vec<u8>>>> {
    use std::{cell::RefCell, os::fd::AsRawFd};

    use io_uring::{IoUring, opcode, types};

    const RING_ENTRIES: u32 = 256;
    const BATCH_LIMIT: usize = 128;

    thread_local! {
        // Lazily initialized once per worker thread; `Some(None)` caches permanent
        // unavailability (e.g. seccomp EPERM) so we never retry `io_uring_setup`.
        static THREAD_RING: RefCell<Option<Option<IoUring>>> = const { RefCell::new(None) };
    }

    THREAD_RING.with(|cell| {
        let mut guard = cell.borrow_mut();
        if guard.is_none() {
            *guard = Some(IoUring::new(RING_ENTRIES).ok());
        }
        let ring = guard.as_mut()?.as_mut()?;

        let raw_fd = file.as_raw_fd();
        let mut out: Vec<Vec<u8>> = Vec::with_capacity(ranges.len());
        for r in ranges {
            let len = match usize::try_from(r.end - r.start) {
                Ok(n) => n,
                Err(_) => return Some(Err(io::Error::other("range exceeds address space"))),
            };
            // Buffers remain pinned at stable heap addresses while submitted to the ring.
            out.push(vec![0u8; len]);
        }

        let mut offset_idx = 0usize;
        while offset_idx < ranges.len() {
            let batch_end = (offset_idx + BATCH_LIMIT).min(ranges.len());
            let mut submitted_count = 0usize;
            let mut next_idx = offset_idx;
            let mut inline_err: Option<io::Error> = None;

            for i in offset_idx..batch_end {
                let r = &ranges[i];
                let buf = &mut out[i];
                if buf.is_empty() {
                    next_idx = i + 1;
                    continue;
                }
                let Ok(read_len) = u32::try_from(buf.len()) else {
                    // Single range > 4 GiB: fallback to pread for this range.
                    if let Err(e) = fill_exact_pread(file, buf, r.start) {
                        inline_err = Some(e);
                        break;
                    }
                    next_idx = i + 1;
                    continue;
                };
                let entry = opcode::Read::new(types::Fd(raw_fd), buf.as_mut_ptr(), read_len)
                    .offset(r.start)
                    .build()
                    .user_data(i as u64);
                // SAFETY: `buf` lives in `out` with fixed capacity and is neither moved nor
                // reallocated until after all CQEs for this batch are reaped below.
                unsafe {
                    if ring.submission().push(&entry).is_err() {
                        break;
                    }
                }
                submitted_count += 1;
                next_idx = i + 1;
            }

            if submitted_count > 0 {
                let mut submit_err: Option<io::Error> = None;
                loop {
                    match ring.submit_and_wait(submitted_count) {
                        Ok(_) => break,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => {
                            submit_err = Some(e);
                            break;
                        }
                    }
                }
                if let Some(err) = submit_err {
                    // Best-effort drain any already-completed CQEs and drop this
                    // thread-local ring so no stale CQEs can leak into future calls.
                    let _ = ring.completion().count();
                    *guard = Some(None);
                    return Some(Err(err));
                }
                let mut reaped = 0usize;
                let mut short_or_retry: Vec<(usize, usize)> = Vec::new();
                let mut first_err: Option<io::Error> = None;
                {
                    let mut cq = ring.completion();
                    while reaped < submitted_count {
                        if let Some(cqe) = cq.next() {
                            reaped += 1;
                            let idx = cqe.user_data() as usize;
                            let res = cqe.result();
                            if res < 0 {
                                let err_code = -res;
                                if err_code == libc::EINTR || err_code == libc::EAGAIN {
                                    short_or_retry.push((idx, 0));
                                } else if first_err.is_none() {
                                    // Do NOT return early: keep reaping all in-flight
                                    // CQEs so the kernel finishes writing to `out`
                                    // before `out` is dropped!
                                    first_err = Some(io::Error::from_raw_os_error(err_code));
                                }
                            } else {
                                let got = res as usize;
                                if got < out[idx].len() {
                                    short_or_retry.push((idx, got));
                                }
                            }
                        } else {
                            drop(cq);
                            loop {
                                match ring.submit_and_wait(submitted_count - reaped) {
                                    Ok(_) => break,
                                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                                    Err(e) => {
                                        let _ = ring.completion().count();
                                        *guard = Some(None);
                                        return Some(Err(e));
                                    }
                                }
                            }
                            cq = ring.completion();
                        }
                    }
                }
                if let Some(err) = first_err {
                    return Some(Err(err));
                }
                for (idx, done) in short_or_retry {
                    let start = ranges[idx].start + done as u64;
                    if let Err(e) = fill_exact_pread(file, &mut out[idx][done..], start) {
                        return Some(Err(e));
                    }
                }
            } else if next_idx == offset_idx && inline_err.is_none() {
                // SQ ring unexpectedly full with zero pushed; fall back to pread safely.
                return None;
            }
            if let Some(err) = inline_err {
                return Some(Err(err));
            }
            offset_idx = next_idx;
        }
        Some(Ok(out))
    })
}

#[cfg(target_os = "linux")]
fn fill_exact_pread(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        match file.read_at(buf, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "short read in io_uring completion tail",
                ));
            }
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn uring_batched_reads_match_exact_bytes_and_invalidate() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        let data: Vec<u8> = (0..1_048_576u32).map(|i| (i.wrapping_mul(31) & 0xFF) as u8).collect();
        f.write_all(&data).unwrap();
        f.flush().unwrap();

        let cached = open_cached(f.path()).unwrap();
        let ranges: Vec<Range<u64>> = (0..64u64)
            .map(|i| {
                let s = i * 16_384 + (i % 7) * 13;
                s..s + 4_096
            })
            .collect();
        let bufs = read_ranges_batched(&cached, &ranges).unwrap();
        assert_eq!(bufs.len(), ranges.len());
        for (r, b) in ranges.iter().zip(&bufs) {
            assert_eq!(b.as_slice(), &data[r.start as usize..r.end as usize]);
        }
        invalidate_fd(f.path());
    }

    #[test]
    fn uring_error_reaps_all_cqes_without_poisoning_ring() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        let data: Vec<u8> = (0..65_536u32).map(|i| (i.wrapping_mul(17) & 0xFF) as u8).collect();
        f.write_all(&data).unwrap();
        f.flush().unwrap();

        let cached = open_cached(f.path()).unwrap();
        // Mix valid ranges and past-EOF ranges in one io_uring batch: must error cleanly
        // (UnexpectedEof on short read tail) AFTER reaping every CQE!
        let bad_ranges = vec![0..4096, 65_536..69_632, 4096..8192, 8192..12_288];
        let err = read_ranges_batched(&cached, &bad_ranges);
        assert!(err.is_err());

        // Subsequent healthy batched read on the SAME thread must return exact bytes
        // (proving zero stale CQEs remained in the thread-local ring).
        let good_ranges = vec![0..4096, 8192..12_288, 32_768..40_960, 61_440..65_536];
        let bufs = read_ranges_batched(&cached, &good_ranges).unwrap();
        for (r, b) in good_ranges.iter().zip(&bufs) {
            assert_eq!(b.as_slice(), &data[r.start as usize..r.end as usize]);
        }
        invalidate_fd(f.path());
    }

    /// Reproducible NVMe cold-page-cache benchmark: legacy `File::open` + serial `pread`
    /// (pre-v4 `block.rs`) vs `FdPool` + Linux `io_uring` batched SQE submission.
    /// Run with:
    /// `cargo test --profile release-prod -p infra --lib -- uring_io::tests::bench_uring --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_uring_vs_legacy_open_pread_nvme() {
        use std::{os::unix::fs::FileExt, time::Instant};
        // 256 MiB file on local NVMe
        let file_bytes: usize = 256 * 1024 * 1024;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        let chunk: Vec<u8> = (0..1024 * 1024).map(|i| (i & 0xFF) as u8).collect();
        for _ in 0..(file_bytes / chunk.len()) {
            f.write_all(&chunk).unwrap();
        }
        f.as_file().sync_all().unwrap();
        let path = f.path().to_path_buf();

        // 1,024 scattered 16 KiB micro-block reads (16 MiB total, ~256 KiB stride)
        let n_reads: usize = 1024;
        let block_len: u64 = 16 * 1024;
        let ranges: Vec<Range<u64>> = (0..n_reads)
            .map(|i| {
                let off = (((i * 262_144) + ((i * 7919) % 16) * 4096) as u64)
                    % (file_bytes as u64 - block_len);
                off..off + block_len
            })
            .collect();

        #[cfg(target_os = "linux")]
        let drop_cache = |p: &Path| {
            use std::os::unix::io::AsRawFd;
            let fp = File::open(p).unwrap();
            unsafe {
                libc::posix_fadvise(fp.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
            }
        };

        // 1. Legacy pattern: per-range File::open + serial read_exact_at
        #[cfg(target_os = "linux")]
        drop_cache(&path);
        let t0 = Instant::now();
        let mut legacy_sum = 0u64;
        for r in &ranges {
            let fp = File::open(&path).unwrap();
            let mut buf = vec![0u8; (r.end - r.start) as usize];
            fp.read_exact_at(&mut buf, r.start).unwrap();
            legacy_sum = legacy_sum.wrapping_add(buf[0] as u64);
        }
        let legacy_ms = t0.elapsed().as_secs_f64() * 1000.0;

        // 2. New v4 pattern: FdPool + batched io_uring (64 ranges per wave, 16 waves)
        #[cfg(target_os = "linux")]
        drop_cache(&path);
        let cached = open_cached(&path).unwrap();
        let t0 = Instant::now();
        let mut uring_sum = 0u64;
        for wave in ranges.chunks(64) {
            let bufs = read_ranges_batched(&cached, wave).unwrap();
            for b in bufs {
                uring_sum = uring_sum.wrapping_add(b[0] as u64);
            }
        }
        let uring_ms = t0.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(legacy_sum, uring_sum);

        // 3. Multi-threaded (8 threads) FdPool + io_uring QD=64 (16 MiB * 8 = 128 MiB cold random 16 KiB reads!)
        #[cfg(target_os = "linux")]
        drop_cache(&path);
        let t0 = Instant::now();
        std::thread::scope(|s| {
            for tid in 0..8usize {
                let p = path.clone();
                let r_slice = &ranges;
                s.spawn(move || {
                    let c = open_cached(&p).unwrap();
                    let mut shifted: Vec<Range<u64>> = r_slice
                        .iter()
                        .map(|r| {
                            let s = (r.start + (tid as u64) * 32_768)
                                % (file_bytes as u64 - block_len);
                            s..s + block_len
                        })
                        .collect();
                    for wave in shifted.chunks_mut(64) {
                        let _ = read_ranges_batched(&c, wave).unwrap();
                    }
                });
            }
        });
        let uring_8t_ms = t0.elapsed().as_secs_f64() * 1000.0;
        invalidate_fd(&path);

        let mb_1t = (n_reads as u64 * block_len) as f64 / 1048576.0;
        let mb_8t = mb_1t * 8.0;
        println!(
            "\n=== NVMe COLD-CACHE RANDOM 16 KiB IO (POSIX_FADV_DONTNEED) ===\n\
             Legacy (File::open+pread, 1T): {:6.2} ms | {:6.1} MiB/s | {:7.0} IOPS\n\
             v4 (FdPool+io_uring QD64, 1T): {:6.2} ms | {:6.1} MiB/s | {:7.0} IOPS | speedup={:.2}x\n\
             v4 (FdPool+io_uring QD64, 8T): {:6.2} ms | {:6.1} MiB/s | {:7.0} IOPS | speedup_bw={:.2}x",
            legacy_ms,
            mb_1t / (legacy_ms / 1000.0),
            n_reads as f64 / (legacy_ms / 1000.0),
            uring_ms,
            mb_1t / (uring_ms / 1000.0),
            n_reads as f64 / (uring_ms / 1000.0),
            legacy_ms / uring_ms,
            uring_8t_ms,
            mb_8t / (uring_8t_ms / 1000.0),
            (n_reads * 8) as f64 / (uring_8t_ms / 1000.0),
            (mb_8t / (uring_8t_ms / 1000.0)) / (mb_1t / (legacy_ms / 1000.0)),
        );
    }
}
