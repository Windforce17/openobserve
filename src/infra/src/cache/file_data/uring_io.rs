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
    alloc::{Layout, alloc_zeroed, dealloc},
    fs::File,
    io,
    ops::Range,
    path::{Path, PathBuf},
    ptr::NonNull,
    sync::{Arc, LazyLock},
};

use bytes::Bytes;
use hashlink::LruCache;
use parking_lot::Mutex;

const FD_POOL_CAPACITY: usize = 4_096;
const FD_POOL_SHARDS: usize = 16;
/// 4 KiB alignment satisfies every 512 B and 4 KiB logical-sector NVMe / EBS block device
/// for Linux `O_DIRECT` offset, length, and user buffer pointer requirements.
pub(crate) const DIRECT_IO_ALIGN: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PageCacheMode {
    /// Ordinary buffered I/O (OS page cache retained).
    Buffered,
    /// Opened with `O_DIRECT` (Linux): 4 KiB-aligned reads/writes bypass OS page cache.
    DirectIo,
    /// `O_DIRECT` was requested but rejected by the filesystem (e.g. `tmpfs`): use
    /// `POSIX_FADV_RANDOM` + post-I/O `POSIX_FADV_DONTNEED` to avoid pinning page cache.
    DontNeed,
}

/// A cached file descriptor paired with its active page-cache bypass mode.
pub(crate) struct CachedFile {
    file: File,
    mode: PageCacheMode,
    requested_direct: bool,
}

impl CachedFile {
    #[cfg(test)]
    pub(crate) fn mode(&self) -> PageCacheMode {
        self.mode
    }
}

/// Heap buffer aligned to [`DIRECT_IO_ALIGN`] (4 KiB), compatible with `Bytes::from_owner`.
pub(crate) struct AlignedBuf {
    ptr: NonNull<u8>,
    len: usize,
    layout: Layout,
}

// SAFETY: `AlignedBuf` owns its heap allocation exclusively; transferring or sharing an
// immutable reference across threads is sound just like `Box<[u8]>`.
unsafe impl Send for AlignedBuf {}
unsafe impl Sync for AlignedBuf {}

impl AlignedBuf {
    pub(crate) fn new_zeroed(len: usize) -> io::Result<Self> {
        if len == 0 {
            return Ok(Self {
                ptr: NonNull::dangling(),
                len: 0,
                layout: Layout::from_size_align(0, DIRECT_IO_ALIGN)
                    .map_err(|e| io::Error::other(e.to_string()))?,
            });
        }
        let layout = Layout::from_size_align(len, DIRECT_IO_ALIGN)
            .map_err(|e| io::Error::other(format!("invalid aligned layout len={len}: {e}")))?;
        // SAFETY: `layout.size() == len > 0` and alignment is a power of two.
        let raw = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(raw)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "aligned alloc failed"))?;
        Ok(Self { ptr, len, layout })
    }

    pub(crate) fn from_slice(src: &[u8]) -> io::Result<Self> {
        let mut buf = Self::new_zeroed(src.len())?;
        buf.as_mut_slice().copy_from_slice(src);
        Ok(buf)
    }

    pub(crate) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        if self.len == 0 {
            &[]
        } else {
            // SAFETY: `ptr` points to `len` initialized bytes owned by `self`.
            unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
        }
    }

    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        if self.len == 0 {
            &mut []
        } else {
            // SAFETY: `ptr` points to `len` initialized bytes exclusively owned by `self`.
            unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
        }
    }

    /// Extract `[start..end]` as `Bytes`: zero-copy when the alignment slack is bounded and
    /// the requested slice is at least one page, or compact copy for tiny sub-page reads so
    /// callers never pin an 8 KiB aligned allocation behind a tiny slice.
    fn into_bytes_slice(self, start: usize, end: usize) -> Bytes {
        let req_len = end.saturating_sub(start);
        if req_len == 0 {
            return Bytes::new();
        }
        if start == 0 && end == self.len {
            return Bytes::from_owner(self);
        }
        if req_len >= DIRECT_IO_ALIGN && self.len.saturating_sub(req_len) <= DIRECT_IO_ALIGN * 2 {
            return Bytes::from_owner(self).slice(start..end);
        }
        Bytes::copy_from_slice(&self.as_slice()[start..end])
    }
}

impl AsRef<[u8]> for AlignedBuf {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        if self.len > 0 {
            // SAFETY: `ptr` was allocated with `self.layout` in `AlignedBuf::new_zeroed`.
            unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
        }
    }
}

struct FdPool {
    shards: Vec<Mutex<LruCache<PathBuf, Arc<CachedFile>>>>,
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

    fn get_or_open(&self, path: &Path, direct_io: bool) -> io::Result<Arc<CachedFile>> {
        let idx = Self::shard_idx(path);
        {
            let mut lru = self.shards[idx].lock();
            if let Some(f) = lru.get(path).cloned() {
                if f.requested_direct == direct_io {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        if f.file.metadata().is_ok_and(|m| m.nlink() > 0) {
                            return Ok(f);
                        }
                    }
                    #[cfg(not(unix))]
                    return Ok(f);
                }
                lru.remove(path);
            }
        }
        let cached = Arc::new(open_file_with_mode(path, direct_io)?);
        let mut lru = self.shards[idx].lock();
        lru.insert(path.to_path_buf(), Arc::clone(&cached));
        Ok(cached)
    }

    fn invalidate(&self, path: &Path) {
        let idx = Self::shard_idx(path);
        self.shards[idx].lock().remove(path);
    }
}

static FD_POOL: LazyLock<FdPool> = LazyLock::new(FdPool::new);

/// Returns `true` when `file` lives on an in-memory Linux filesystem (`tmpfs`/`ramfs`) where
/// Linux 6.12+ accepts `open(..., O_DIRECT)` without `EINVAL` even though pages always remain
/// resident in the OS page cache.
#[cfg(target_os = "linux")]
#[allow(clippy::unnecessary_cast)]
pub(super) fn is_memory_backed_fs(file: &File) -> bool {
    use std::os::fd::AsRawFd;
    const RAMFS_MAGIC: i64 = 0x8584_58f6;
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `stat` is valid writable storage for `fstatfs` on an open descriptor.
    if unsafe { libc::fstatfs(file.as_raw_fd(), &mut stat) } != 0 {
        return false;
    }
    // `statfs.f_type` and `libc::TMPFS_MAGIC` vary in signedness/width across glibc/musl/arches.
    let f_type = stat.f_type as i64;
    f_type == libc::TMPFS_MAGIC as i64 || f_type == RAMFS_MAGIC
}

fn open_file_with_mode(path: &Path, direct_io: bool) -> io::Result<CachedFile> {
    #[cfg(target_os = "linux")]
    if direct_io {
        use std::os::unix::fs::OpenOptionsExt;
        match std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECT)
            .open(path)
        {
            Ok(file) if !is_memory_backed_fs(&file) => {
                return Ok(CachedFile {
                    file,
                    mode: PageCacheMode::DirectIo,
                    requested_direct: true,
                });
            }
            Ok(_) => {
                let file = File::open(path)?;
                advise_random(&file);
                return Ok(CachedFile {
                    file,
                    mode: PageCacheMode::DontNeed,
                    requested_direct: true,
                });
            }
            Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
                // Filesystems without `O_DIRECT` (e.g. `tmpfs`): fall back cleanly to
                // buffered I/O with kernel readahead disabled + post-read DONTNEED.
                let file = File::open(path)?;
                advise_random(&file);
                return Ok(CachedFile {
                    file,
                    mode: PageCacheMode::DontNeed,
                    requested_direct: true,
                });
            }
            Err(e) => return Err(e),
        }
    }
    let file = File::open(path)?;
    Ok(CachedFile {
        file,
        mode: PageCacheMode::Buffered,
        requested_direct: direct_io,
    })
}

#[cfg(target_os = "linux")]
fn advise_random(file: &File) {
    use std::os::fd::AsRawFd;
    // SAFETY: plain advisory syscall on an open descriptor; errors are non-fatal.
    unsafe {
        libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_RANDOM);
    }
}

/// Flush dirty pages in `[offset, offset + len)` to disk and drop them from the OS page cache.
/// Must wait for writeback before `POSIX_FADV_DONTNEED`, because Linux ignores `DONTNEED` on
/// dirty pages.
#[cfg(target_os = "linux")]
pub(crate) fn flush_and_drop_page_cache(file: &File, spans: &[(u64, usize)]) {
    use std::os::fd::AsRawFd;
    if spans.is_empty() {
        return;
    }
    let fd = file.as_raw_fd();
    // Pass 1: kick off async writeback for all spans together so EBS/NVMe batches them.
    for &(offset, len) in spans {
        if len == 0 {
            continue;
        }
        let (Ok(off), Ok(n)) = (libc::off64_t::try_from(offset), libc::off64_t::try_from(len))
        else {
            continue;
        };
        // SAFETY: advisory writeback syscall on a valid open file descriptor.
        unsafe {
            libc::sync_file_range(fd, off, n, libc::SYNC_FILE_RANGE_WRITE);
        }
    }
    // Pass 2: wait for each span to become clean, then evict its pages from the page cache.
    let align = DIRECT_IO_ALIGN as u64;
    for &(offset, len) in spans {
        if len == 0 {
            continue;
        }
        let (Ok(off), Ok(n)) = (libc::off64_t::try_from(offset), libc::off64_t::try_from(len))
        else {
            continue;
        };
        let flags = libc::SYNC_FILE_RANGE_WAIT_BEFORE
            | libc::SYNC_FILE_RANGE_WRITE
            | libc::SYNC_FILE_RANGE_WAIT_AFTER;
        // Align the `POSIX_FADV_DONTNEED` range outward to 4 KiB page boundaries so an
        // unaligned EOF tail (e.g. from `block.rs` buffered remainder) does not get rounded down
        // past its partial page by `mm/fadvise.c`.
        let adv_start = offset & !(align - 1);
        let adv_end = offset
            .saturating_add(len as u64)
            .saturating_add(align - 1)
            & !(align - 1);
        // SAFETY: valid open fd; failures are non-fatal hints.
        unsafe {
            libc::sync_file_range(fd, off, n, flags);
        }
        advise_dontneed_span(fd, adv_start, adv_end.saturating_sub(adv_start));
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn flush_and_drop_page_cache(_file: &File, _spans: &[(u64, usize)]) {}

#[cfg(target_os = "linux")]
fn drop_read_page_cache(file: &File, ranges: &[Range<u64>]) {
    use std::os::fd::AsRawFd;
    let align = DIRECT_IO_ALIGN as u64;
    let mut spans: Vec<(u64, u64)> = ranges
        .iter()
        .filter(|r| !r.is_empty())
        .map(|r| {
            let s = r.start & !(align - 1);
            let e = r.end.saturating_add(align - 1) & !(align - 1);
            (s, e)
        })
        .collect();
    if spans.is_empty() {
        return;
    }
    spans.sort_unstable_by_key(|&(s, _)| s);
    let fd = file.as_raw_fd();
    let (mut cur_s, mut cur_e) = spans[0];
    for &(s, e) in &spans[1..] {
        if s <= cur_e {
            cur_e = cur_e.max(e);
        } else {
            advise_dontneed_span(fd, cur_s, cur_e - cur_s);
            cur_s = s;
            cur_e = e;
        }
    }
    advise_dontneed_span(fd, cur_s, cur_e - cur_s);
}

#[cfg(target_os = "linux")]
fn advise_dontneed_span(fd: std::os::fd::RawFd, offset: u64, len: u64) {
    if let (Ok(off), Ok(n)) = (libc::off_t::try_from(offset), libc::off_t::try_from(len)) {
        // SAFETY: valid open fd; `POSIX_FADV_DONTNEED` is an advisory eviction hint.
        unsafe {
            libc::posix_fadvise(fd, off, n, libc::POSIX_FADV_DONTNEED);
        }
    }
}

/// Drop any cached descriptor for `path` (called when evicting/unlinking a block-cache file).
pub(crate) fn invalidate_fd(path: &Path) {
    FD_POOL.invalidate(path);
}

/// Open `path` through the bounded LRU FD cache.
pub(crate) fn open_cached(path: &Path, direct_io: bool) -> io::Result<Arc<CachedFile>> {
    FD_POOL.get_or_open(path, direct_io)
}

/// Read many `(offset..end)` ranges from `file` in parallel using Linux `io_uring`
/// when available (and `ranges.len() >= 2`), falling back cleanly to `pread` otherwise.
///
/// When `file` was opened with `O_DIRECT`, every range is expanded to 4 KiB-aligned bounds
/// into a 4 KiB-aligned buffer and sliced back to the exact requested bytes (zero-copy for
/// page-sized+ reads). When running in `DontNeed` mode, read spans are evicted from the OS
/// page cache immediately after reading.
pub(crate) fn read_ranges_batched(
    cached: &CachedFile,
    ranges: &[Range<u64>],
) -> io::Result<Vec<Bytes>> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    #[cfg(target_os = "linux")]
    if cached.mode == PageCacheMode::DirectIo {
        if ranges.len() >= 2
            && let Some(res) = try_read_ranges_io_uring_direct(&cached.file, ranges)
        {
            return res;
        }
        return read_ranges_pread_direct(&cached.file, ranges);
    }

    let res = {
        #[cfg(target_os = "linux")]
        if ranges.len() >= 2
            && let Some(res) = try_read_ranges_io_uring(&cached.file, ranges)
        {
            res
        } else {
            read_ranges_pread(&cached.file, ranges, cached.mode == PageCacheMode::DontNeed)
        }
        #[cfg(not(target_os = "linux"))]
        read_ranges_pread(&cached.file, ranges, false)
    };
    #[cfg(target_os = "linux")]
    if res.is_ok() && cached.mode == PageCacheMode::DontNeed {
        drop_read_page_cache(&cached.file, ranges);
    }
    res
}

fn read_ranges_pread(
    file: &File,
    ranges: &[Range<u64>],
    disable_readahead: bool,
) -> io::Result<Vec<Bytes>> {
    let mut out = Vec::with_capacity(ranges.len());
    for r in ranges {
        let len = usize::try_from(r.end - r.start)
            .map_err(|_| io::Error::other("range exceeds address space"))?;
        if disable_readahead {
            let mut buf = Vec::with_capacity(len);
            #[cfg(unix)]
            super::pread_append_with(file, &mut buf, r.start, len, None)?;
            #[cfg(not(unix))]
            super::pread_append(file, &mut buf, r.start, len)?;
            out.push(Bytes::from(buf));
        } else {
            out.push(Bytes::from(super::pread_vec(file, r.start, len)?));
        }
    }
    Ok(out)
}

#[cfg(target_os = "linux")]
struct DirectReadPlan {
    aligned_start: u64,
    req_offset: usize,
    req_end: usize,
    buf: AlignedBuf,
}

#[cfg(target_os = "linux")]
fn plan_direct_reads(ranges: &[Range<u64>]) -> io::Result<Vec<DirectReadPlan>> {
    let align = DIRECT_IO_ALIGN as u64;
    let mut plans = Vec::with_capacity(ranges.len());
    for r in ranges {
        if r.is_empty() {
            plans.push(DirectReadPlan {
                aligned_start: 0,
                req_offset: 0,
                req_end: 0,
                buf: AlignedBuf::new_zeroed(0)?,
            });
            continue;
        }
        let aligned_start = r.start & !(align - 1);
        let aligned_end = r
            .end
            .checked_add(align - 1)
            .ok_or_else(|| io::Error::other("aligned range end overflow"))?
            & !(align - 1);
        let aligned_len = usize::try_from(aligned_end - aligned_start)
            .map_err(|_| io::Error::other("aligned range exceeds address space"))?;
        let req_offset = (r.start - aligned_start) as usize;
        let req_end = (r.end - aligned_start) as usize;
        plans.push(DirectReadPlan {
            aligned_start,
            req_offset,
            req_end,
            buf: AlignedBuf::new_zeroed(aligned_len)?,
        });
    }
    Ok(plans)
}

#[cfg(target_os = "linux")]
fn read_ranges_pread_direct(file: &File, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
    let mut plans = plan_direct_reads(ranges)?;
    let mut out = Vec::with_capacity(plans.len());
    for p in plans.drain(..) {
        if p.req_end == 0 {
            out.push(Bytes::new());
            continue;
        }
        let mut buf = p.buf;
        fill_direct_exact_pread(file, buf.as_mut_slice(), p.aligned_start, 0, p.req_end)?;
        out.push(buf.into_bytes_slice(p.req_offset, p.req_end));
    }
    Ok(out)
}

#[cfg(target_os = "linux")]
fn try_read_ranges_io_uring_direct(
    file: &File,
    ranges: &[Range<u64>],
) -> Option<io::Result<Vec<Bytes>>> {
    use std::{cell::RefCell, os::fd::AsRawFd};

    use io_uring::{IoUring, opcode, types};

    const RING_ENTRIES: u32 = 256;
    const BATCH_LIMIT: usize = 128;

    thread_local! {
        static THREAD_DIRECT_RING: RefCell<Option<Option<IoUring>>> = const { RefCell::new(None) };
    }

    THREAD_DIRECT_RING.with(|cell| {
        let mut guard = cell.borrow_mut();
        if guard.is_none() {
            *guard = Some(IoUring::new(RING_ENTRIES).ok());
        }
        let ring = guard.as_mut()?.as_mut()?;

        let raw_fd = file.as_raw_fd();
        let mut plans = match plan_direct_reads(ranges) {
            Ok(p) => p,
            Err(e) => return Some(Err(e)),
        };

        let mut offset_idx = 0usize;
        while offset_idx < plans.len() {
            let batch_end = (offset_idx + BATCH_LIMIT).min(plans.len());
            let mut submitted_count = 0usize;
            let mut next_idx = offset_idx;
            let mut inline_err: Option<io::Error> = None;

            for (i, plan) in plans.iter_mut().enumerate().take(batch_end).skip(offset_idx) {
                if plan.req_end == 0 {
                    next_idx = i + 1;
                    continue;
                }
                let Ok(read_len) = u32::try_from(plan.buf.len()) else {
                    if let Err(e) = fill_direct_exact_pread(
                        file,
                        plan.buf.as_mut_slice(),
                        plan.aligned_start,
                        0,
                        plan.req_end,
                    ) {
                        inline_err = Some(e);
                        break;
                    }
                    next_idx = i + 1;
                    continue;
                };
                let entry =
                    opcode::Read::new(types::Fd(raw_fd), plan.buf.as_mut_ptr(), read_len)
                        .offset(plan.aligned_start)
                        .build()
                        .user_data(i as u64);
                // SAFETY: `plan.buf` owns a pinned heap allocation whose address does not move
                // while `plans` is live and all CQEs for this batch are reaped below.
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
                                    // Always reap all remaining CQEs before dropping `plans`!
                                    first_err = Some(io::Error::from_raw_os_error(err_code));
                                }
                            } else {
                                let got = res as usize;
                                // For `O_DIRECT` reads spanning an unaligned EOF, the kernel
                                // legitimately returns `file_size - aligned_start < aligned_len`.
                                // Any return >= `req_end` fully covers the caller's range!
                                if got < plans[idx].req_end {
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
                    let p = &mut plans[idx];
                    if let Err(e) = fill_direct_exact_pread(
                        file,
                        p.buf.as_mut_slice(),
                        p.aligned_start,
                        done,
                        p.req_end,
                    ) {
                        return Some(Err(e));
                    }
                }
            } else if next_idx == offset_idx && inline_err.is_none() {
                return None;
            }
            if let Some(err) = inline_err {
                return Some(Err(err));
            }
            offset_idx = next_idx;
        }

        let out = plans
            .into_iter()
            .map(|p| p.buf.into_bytes_slice(p.req_offset, p.req_end))
            .collect();
        Some(Ok(out))
    })
}

#[cfg(target_os = "linux")]
fn fill_direct_exact_pread(
    file: &File,
    buf: &mut [u8],
    aligned_start: u64,
    mut done: usize,
    req_end: usize,
) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    while done < req_end {
        // Keep every `O_DIRECT` retry aligned to `DIRECT_IO_ALIGN` (4 KiB).
        let retry_pos = done & !(DIRECT_IO_ALIGN - 1);
        match file.read_at(&mut buf[retry_pos..], aligned_start + retry_pos as u64) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "short O_DIRECT read before requested range end",
                ));
            }
            Ok(n) => {
                let new_done = retry_pos + n;
                if new_done <= done {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "stalled O_DIRECT read before requested range end",
                    ));
                }
                done = new_done;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn try_read_ranges_io_uring(file: &File, ranges: &[Range<u64>]) -> Option<io::Result<Vec<Bytes>>> {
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
        Some(Ok(out.into_iter().map(Bytes::from).collect()))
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

        for direct_io in [false, true] {
            let cached = open_cached(f.path(), direct_io).unwrap();
            let ranges: Vec<Range<u64>> = (0..64u64)
                .map(|i| {
                    let s = i * 16_384 + (i % 7) * 13;
                    s..s + 4_096
                })
                .collect();
            let bufs = read_ranges_batched(&cached, &ranges).unwrap();
            assert_eq!(bufs.len(), ranges.len());
            for (r, b) in ranges.iter().zip(&bufs) {
                assert_eq!(b.as_ref(), &data[r.start as usize..r.end as usize]);
            }
        }
        invalidate_fd(f.path());
    }

    #[test]
    fn uring_error_reaps_all_cqes_without_poisoning_ring() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        let data: Vec<u8> = (0..65_536u32).map(|i| (i.wrapping_mul(17) & 0xFF) as u8).collect();
        f.write_all(&data).unwrap();
        f.flush().unwrap();

        for direct_io in [false, true] {
            let cached = open_cached(f.path(), direct_io).unwrap();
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
                assert_eq!(b.as_ref(), &data[r.start as usize..r.end as usize]);
            }
        }
        invalidate_fd(f.path());
    }

    #[test]
    fn direct_io_handles_unaligned_eof_and_subpage_reads() {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        // Non-4 KiB-aligned file length (10,003 bytes) exercises short O_DIRECT EOF reads.
        let data: Vec<u8> = (0..10_003u32).map(|i| (i.wrapping_mul(13) & 0xFF) as u8).collect();
        f.write_all(&data).unwrap();
        f.flush().unwrap();

        let cached = open_cached(f.path(), true).unwrap();
        // Single range (pread path) touching unaligned EOF:
        let single = read_ranges_batched(&cached, &[9_000..10_003]).unwrap();
        assert_eq!(single[0].as_ref(), &data[9_000..10_003]);

        // Multi-range (io_uring path) mixing subpage, cross-page, and unaligned EOF:
        let ranges = vec![0..17, 4_090..4_110, 8_192..10_003, 9_999..10_003, 500..500];
        let bufs = read_ranges_batched(&cached, &ranges).unwrap();
        for (r, b) in ranges.iter().zip(&bufs) {
            assert_eq!(b.as_ref(), &data[r.start as usize..r.end as usize]);
        }

        // Straddling past EOF must still fail with UnexpectedEof:
        let err = read_ranges_batched(&cached, &[0..16, 9_990..10_010]);
        assert!(err.is_err());
        invalidate_fd(f.path());
    }

    #[cfg(target_os = "linux")]
    fn resident_page_count(path: &Path, len: usize) -> usize {
        use std::os::fd::AsRawFd;
        if len == 0 {
            return 0;
        }
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) as usize };
        let n_pages = len.div_ceil(page_size);
        let file = File::open(path).unwrap();
        let map = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        assert_ne!(map, libc::MAP_FAILED, "mmap failed");
        let mut vec = vec![0u8; n_pages];
        let rc = unsafe { libc::mincore(map, len, vec.as_mut_ptr()) };
        unsafe {
            libc::munmap(map, len);
        }
        assert_eq!(rc, 0, "mincore failed");
        vec.iter().filter(|&&b| (b & 1) != 0).count()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_io_bypasses_os_page_cache_verified_with_mincore() {
        // Prefer `CARGO_TARGET_DIR` (when set externally) or `CARGO_MANIFEST_DIR/../../target`
        // so the temp file sits on the real local filesystem (ext4/xfs/NVMe) instead of `/tmp`
        // (`tmpfs`).
        let dir = std::env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .filter(|p| p.is_dir())
            .or_else(|| {
                let p = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target");
                p.is_dir().then_some(p)
            })
            .map(|p| tempfile::tempdir_in(p).unwrap())
            .unwrap_or_else(|| tempfile::tempdir().unwrap());
        let path = dir.path().join("direct_mincore_test.bin");
        // 256 KiB + 333-byte unaligned EOF tail
        let total_len = 256 * 1024 + 333;
        let data: Vec<u8> = (0..total_len as u32)
            .map(|i| (i.wrapping_mul(29) ^ (i >> 8)) as u8)
            .collect();
        {
            let mut f = File::create(&path).unwrap();
            f.write_all(&data).unwrap();
            f.flush().unwrap();
            // `sync_file_range` uses `WB_SYNC_NONE` and on ext4 `delalloc` may leave dirty folios
            // under concurrent writeback; `sync_data` (`WB_SYNC_ALL`) guarantees the buffered
            // fixture file is completely clean before `POSIX_FADV_DONTNEED` evicts it.
            f.sync_data().unwrap();
            flush_and_drop_page_cache(&f, &[(0, total_len)]);
        }

        let cached = open_cached(&path, true).unwrap();
        if cached.mode() == PageCacheMode::DirectIo {
            assert_eq!(
                resident_page_count(&path, total_len),
                0,
                "fixture file must start with 0 resident pages before O_DIRECT reads"
            );
        }
        // Exercise both single-range (`pread`) and multi-range (`io_uring`) paths across
        // 64 KiB aligned blocks, sub-page unaligned windows, and the unaligned EOF tail.
        let single = read_ranges_batched(&cached, &[65_536..131_072]).unwrap();
        assert_eq!(single[0].as_ref(), &data[65_536..131_072]);
        let ranges = vec![
            0..65_536,
            131_072..196_608,
            196_608 + 17..262_144 - 19,
            262_144..total_len as u64,
        ];
        let bufs = read_ranges_batched(&cached, &ranges).unwrap();
        for (r, b) in ranges.iter().zip(&bufs) {
            assert_eq!(b.as_ref(), &data[r.start as usize..r.end as usize]);
        }

        if cached.mode() == PageCacheMode::DirectIo {
            let resident = resident_page_count(&path, total_len);
            assert_eq!(
                resident, 0,
                "O_DIRECT reads must leave 0 resident OS page-cache pages (got {resident})"
            );
        }
        invalidate_fd(&path);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_io_falls_back_cleanly_on_tmpfs() {
        let tmp = PathBuf::from("/tmp");
        if !tmp.is_dir() {
            return;
        }
        let dir = tempfile::tempdir_in(&tmp).unwrap();
        let path = dir.path().join("tmpfs_direct_fallback.bin");
        let data: Vec<u8> = (0..(16 * 1024 + 77) as u32)
            .map(|i| (i.wrapping_mul(17) ^ (i >> 5)) as u8)
            .collect();
        {
            let mut f = File::create(&path).unwrap();
            f.write_all(&data).unwrap();
            f.flush().unwrap();
            if !is_memory_backed_fs(&f) {
                return;
            }
        }
        let cached = open_cached(&path, true).unwrap();
        assert_eq!(
            cached.mode(),
            PageCacheMode::DontNeed,
            "tmpfs must fall back to PageCacheMode::DontNeed even when kernel accepts open(O_DIRECT)"
        );
        let bufs = read_ranges_batched(&cached, &[0..4096, 8192..data.len() as u64]).unwrap();
        assert_eq!(bufs[0].as_ref(), &data[0..4096]);
        assert_eq!(bufs[1].as_ref(), &data[8192..]);
        invalidate_fd(&path);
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
        let cached = open_cached(&path, true).unwrap();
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
                    let c = open_cached(&p, true).unwrap();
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
