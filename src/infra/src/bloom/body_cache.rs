// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! Cross-query in-memory cache of `.bf` body slices (whole field sections or
//! individual block rows).
//!
//! A `.bf` object is write-once and immutable (its path embeds `bloom_ver`),
//! so any byte range `(account, path, start, end)` is valid for the object's
//! lifetime. Caching whole sections for multi-value `IN (...)` lookups and
//! single rows for repeated point lookups avoids `BlockCache` 16/64 KiB write
//! amplification and `FillQueue` drops, making warm `.bf` probes zero-I/O.

use std::{ops::Range, sync::LazyLock};

use bytes::Bytes;
use hashlink::LruCache;
use parking_lot::Mutex;

/// Approximate per-entry hash-table / linked-list node overhead in `hashlink::LruCache`.
const LRU_NODE_OVERHEAD_BYTES: usize = 64;

/// Global `.bf` body cache. Sized via
/// [`config::Config::limit::bloom_body_cache_max_size`]
/// (env: `ZO_BLOOM_BODY_CACHE_MAX_SIZE`, default 256 MB; `0` disables).
pub static BLOOM_BODY_CACHE: LazyLock<BloomBodyCache> = LazyLock::new(|| {
    let max = config::get_config().limit.bloom_body_cache_max_size;
    BloomBodyCache::published(max)
});

/// Cache key identifying an immutable byte range inside a `.bf` object.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct BloomBodyKey {
    account: String,
    path: String,
    start: u64,
    end: u64,
}

impl BloomBodyKey {
    fn new(account: &str, path: &str, start: u64, end: u64) -> Self {
        Self {
            account: account.to_string(),
            path: path.to_string(),
            start,
            end,
        }
    }

    fn entry_overhead(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.account.capacity()
            + self.path.capacity()
            + LRU_NODE_OVERHEAD_BYTES
    }
}

/// Byte-bounded LRU cache for `.bf` body byte ranges.
pub struct BloomBodyCache {
    inner: Mutex<Inner>,
    max_bytes: usize,
    max_entry_bytes: usize,
    published: bool,
}

struct Inner {
    lru: LruCache<BloomBodyKey, (Bytes, usize)>,
    total: usize,
}

impl BloomBodyCache {
    /// Standalone instance for unit tests (does not touch process metrics).
    pub fn new(max_bytes: usize) -> Self {
        Self::build(max_bytes, false)
    }

    fn published(max_bytes: usize) -> Self {
        Self::build(max_bytes, true)
    }

    fn build(max_bytes: usize, published: bool) -> Self {
        // Keep any single section from dominating the cache.
        let max_entry_bytes = (max_bytes / 8).max(if max_bytes > 0 { 64 * 1024 } else { 0 });
        Self {
            inner: Mutex::new(Inner {
                lru: LruCache::new_unbounded(),
                total: 0,
            }),
            max_bytes,
            max_entry_bytes: max_entry_bytes.min(max_bytes),
            published,
        }
    }

    pub fn enabled(&self) -> bool {
        self.max_bytes > 0
    }

    pub fn max_entry_bytes(&self) -> usize {
        self.max_entry_bytes
    }

    fn publish(&self, inner: &Inner) {
        if !self.published {
            return;
        }
        config::metrics::BLOOM_BODY_CACHE_BYTES
            .with_label_values::<&str>(&[])
            .set(inner.total.min(i64::MAX as usize) as i64);
        config::metrics::BLOOM_BODY_CACHE_ENTRIES
            .with_label_values::<&str>(&[])
            .set(inner.lru.len().min(i64::MAX as usize) as i64);
    }

    fn count_lookups(&self, hits: u64, misses: u64) {
        if !self.published {
            return;
        }
        if hits > 0 {
            config::metrics::BLOOM_BODY_CACHE_LOOKUPS_TOTAL
                .with_label_values(&["hit"])
                .inc_by(hits);
        }
        if misses > 0 {
            config::metrics::BLOOM_BODY_CACHE_LOOKUPS_TOTAL
                .with_label_values(&["miss"])
                .inc_by(misses);
        }
    }

    /// Look up cached bytes for `(account, path, start, end)` (a hit refreshes recency).
    #[cfg(test)]
    pub fn get(&self, account: &str, path: &str, start: u64, end: u64) -> Option<Bytes> {
        if self.max_bytes == 0 {
            return None;
        }
        let key = BloomBodyKey::new(account, path, start, end);
        let found = self
            .inner
            .lock()
            .lru
            .get(&key)
            .map(|(bytes, _)| bytes.clone());
        if found.is_some() {
            self.count_lookups(1, 0);
        } else {
            self.count_lookups(0, 1);
        }
        found
    }

    /// Batched single-lock lookup for one field section: checks `section_range`
    /// first, and only falls back to checking `unique_ranges` on section miss.
    ///
    /// Acquires the cache mutex once per `.bf` section instead of once per
    /// probed value (e.g. 1 lock instead of 51 for `IN(50)`).
    pub fn get_section_or_rows(
        &self,
        account: &str,
        path: &str,
        section_range: Option<Range<u64>>,
        unique_ranges: &[Range<u64>],
    ) -> (Option<Bytes>, Vec<Option<Bytes>>) {
        if self.max_bytes == 0 {
            return (None, vec![None; unique_ranges.len()]);
        }
        let mut inner = self.inner.lock();
        if let Some(sr) = section_range {
            let sec_key = BloomBodyKey::new(account, path, sr.start, sr.end);
            if let Some((bytes, _)) = inner.lru.get(&sec_key)
                && bytes.len() as u64 == sr.end.saturating_sub(sr.start)
            {
                let hit = bytes.clone();
                drop(inner);
                self.count_lookups(1, 0);
                return (Some(hit), Vec::new());
            }
        }
        let mut hits = 0u64;
        let mut misses = 0u64;
        let mut out = Vec::with_capacity(unique_ranges.len());
        for r in unique_ranges {
            let key = BloomBodyKey::new(account, path, r.start, r.end);
            if let Some((bytes, _)) = inner.lru.get(&key)
                && bytes.len() as u64 == r.end.saturating_sub(r.start)
            {
                hits += 1;
                out.push(Some(bytes.clone()));
            } else {
                misses += 1;
                out.push(None);
            }
        }
        drop(inner);
        self.count_lookups(hits, misses);
        (None, out)
    }

    /// Insert bytes for `(account, path, start, end)`. First write wins (immutable `.bf`).
    /// Oversized entries (> `max_entry_bytes`) or disabled cache (`0`) are skipped.
    ///
    /// Copies `bytes` into a compact, exact-sized `Bytes` allocation so zero-copy
    /// slices carved from 64 KiB–4 MiB `BlockCache` fill buffers never pin their
    /// backing allocation in RAM past `max_bytes`.
    pub fn put(&self, account: &str, path: &str, start: u64, end: u64, bytes: Bytes) {
        if self.max_bytes == 0 {
            return;
        }
        let key = BloomBodyKey::new(account, path, start, end);
        let accounted = key.entry_overhead().saturating_add(bytes.len());
        if accounted > self.max_entry_bytes {
            return;
        }
        // Detach from any larger backing buffer (e.g. a 64 KiB block-cache fill)
        // before storing so resident heap matches `accounted`.
        let compact = Bytes::copy_from_slice(&bytes);
        let mut inner = self.inner.lock();
        if inner.lru.contains_key(&key) {
            return;
        }
        inner.lru.insert(key, (compact, accounted));
        inner.total += accounted;
        while inner.total > self.max_bytes {
            match inner.lru.remove_lru() {
                Some((_, (_, evicted))) => inner.total -= evicted,
                None => break,
            }
        }
        self.publish(&inner);
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.inner.lock().lru.len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[cfg(test)]
    pub fn bytes(&self) -> usize {
        self.inner.lock().total
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_body_cache_round_trip_and_lru_eviction() {
        let payload = Bytes::from(vec![7u8; 1024]);
        let unit = BloomBodyKey::new("acct", "p1", 0, 1024).entry_overhead() + payload.len();
        let c = BloomBodyCache::new(unit * 2 + unit / 2);

        c.put("acct", "p1", 0, 1024, payload.clone());
        c.put("acct", "p2", 0, 1024, payload.clone());
        assert_eq!(c.len(), 2);
        // Touch p1 so p2 becomes LRU
        assert_eq!(c.get("acct", "p1", 0, 1024).as_ref(), Some(&payload));

        c.put("acct", "p3", 0, 1024, payload.clone());
        assert_eq!(c.len(), 2);
        assert!(c.get("acct", "p1", 0, 1024).is_some());
        assert!(c.get("acct", "p2", 0, 1024).is_none());
        assert!(c.get("acct", "p3", 0, 1024).is_some());
    }

    #[test]
    fn test_body_cache_disabled_and_per_entry_cap() {
        let disabled = BloomBodyCache::new(0);
        assert!(!disabled.enabled());
        disabled.put("acct", "p", 0, 32, Bytes::from(vec![1u8; 32]));
        assert!(disabled.is_empty());
        assert!(disabled.get("acct", "p", 0, 32).is_none());

        // 2 MiB budget -> max_entry_bytes = 256 KiB; a 300 KiB entry must not displace the cache.
        let capped = BloomBodyCache::new(2 * 1024 * 1024);
        assert_eq!(capped.max_entry_bytes(), 256 * 1024);
        capped.put("acct", "big", 0, 300 * 1024, Bytes::from(vec![0u8; 300 * 1024]));
        assert!(capped.is_empty());

        capped.put("acct", "ok", 0, 1024, Bytes::from(vec![2u8; 1024]));
        assert_eq!(capped.len(), 1);
    }

    #[test]
    fn test_body_cache_duplicate_put_keeps_first_and_isolates_accounts() {
        let c = BloomBodyCache::new(1024 * 1024);
        let first = Bytes::from_static(b"first");
        let second = Bytes::from_static(b"secon");
        let other_acct = Bytes::from_static(b"other");
        c.put("acct-a", "p", 10, 15, first.clone());
        c.put("acct-a", "p", 10, 15, second);
        c.put("acct-b", "p", 10, 15, other_acct.clone());
        assert_eq!(c.get("acct-a", "p", 10, 15), Some(first));
        assert_eq!(c.get("acct-b", "p", 10, 15), Some(other_acct));
        assert_eq!(c.len(), 2);
    }

    #[test]
    fn test_body_cache_detaches_sliced_parent_buffer_and_batch_lookup() {
        let c = BloomBodyCache::new(1024 * 1024);
        // Simulate a 32-byte slice carved zero-copy from a 64 KiB BlockCache fill buffer.
        let parent = Bytes::from(vec![42u8; 64 * 1024]);
        let slice = parent.slice(128..160);
        let slice_ptr = slice.as_ptr();
        c.put("acct", "p", 128, 160, slice);

        let cached = c.get("acct", "p", 128, 160).unwrap();
        assert_eq!(cached.len(), 32);
        assert_ne!(
            cached.as_ptr(),
            slice_ptr,
            "stored entry must own a compact allocation rather than pinning the 64 KiB parent"
        );

        // Batch lookup hits cached row and misses uncached row in one lock.
        let (sec, rows) = c.get_section_or_rows("acct", "p", Some(0..1024), &[128..160, 256..288]);
        assert!(sec.is_none());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].as_ref(), Some(&cached));
        assert!(rows[1].is_none());

        // Whole-section hit short-circuits per-row lookups.
        let sec_payload = Bytes::from(vec![9u8; 1024]);
        c.put("acct", "p", 0, 1024, sec_payload.clone());
        let (sec, rows) = c.get_section_or_rows("acct", "p", Some(0..1024), &[128..160, 256..288]);
        assert_eq!(sec.as_ref(), Some(&sec_payload));
        assert!(rows.is_empty());
    }
}
