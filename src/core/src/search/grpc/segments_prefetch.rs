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

//! Querier-side prefetch of unbuilt WAL segments.
//!
//! A query over the live tail reads every unbuilt segment the leader assigns
//! to this querier. A segment that no earlier query touched costs one object
//! store GET inside the query. This job polls `wal_segments` for newly
//! registered segments and downloads the ones the querier ring assigns to this
//! node, with the same key the leader hashes (`partition_file_by_hash`), so a
//! query finds them in the cache.
//!
//! It is an optimisation only: a segment it misses (ring change, a query on a
//! node subset, a failed download) is fetched by the query as before. Cached
//! segments are not removed when they are built; the cache pool evicts them by
//! capacity (`ZO_DISK_SEGMENT_CACHE_MAX_SIZE` gives segments their own pool).

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use config::{
    cluster::{LOCAL_NODE, is_offline},
    get_config,
    meta::cluster::{Role, RoleGroup},
};
use infra::{
    cluster,
    wal_segments::{self, SegmentPrefetchMeta},
};
use tokio::sync::Semaphore;

/// Rows read per poll. A full page is followed by the next one at once.
const PAGE_ROWS: usize = 1000;
/// Ids below the largest one read that every poll reads again: an id is
/// assigned at INSERT and visible at COMMIT, so a lower id can appear after a
/// higher one. At high registration rates this covers tens of seconds of writes.
const REREAD_IDS: i64 = 256;
const SUMMARY_INTERVAL: Duration = Duration::from_secs(60);

/// Spawn the prefetch loop under supervision: an unwind restarts it.
pub fn spawn() {
    tokio::task::spawn(async move {
        loop {
            match tokio::task::spawn(run()).await {
                Ok(()) => {
                    log::info!("[SEGMENT:PREFETCH] exited cleanly");
                    break;
                }
                Err(e) => log::error!("[SEGMENT:PREFETCH] panicked, restarting in 5s: {e}"),
            }
            if is_offline() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
}

#[derive(Default)]
struct Summary {
    polls: AtomicU64,
    poll_errors: AtomicU64,
    listed: AtomicU64,
    owned: AtomicU64,
    downloaded: AtomicU64,
    downloaded_bytes: AtomicU64,
    already_cached: AtomicU64,
    failed: AtomicU64,
    dropped_backpressure: AtomicU64,
}

impl Summary {
    fn swap_snapshot(&self) -> (u64, u64, u64, u64, u64, u64, u64, u64, u64) {
        (
            self.polls.swap(0, Ordering::Relaxed),
            self.poll_errors.swap(0, Ordering::Relaxed),
            self.listed.swap(0, Ordering::Relaxed),
            self.owned.swap(0, Ordering::Relaxed),
            self.downloaded.swap(0, Ordering::Relaxed),
            self.downloaded_bytes.swap(0, Ordering::Relaxed),
            self.already_cached.swap(0, Ordering::Relaxed),
            self.failed.swap(0, Ordering::Relaxed),
            self.dropped_backpressure.swap(0, Ordering::Relaxed),
        )
    }
}

async fn run() {
    let cfg = get_config();
    let interval = Duration::from_millis(cfg.common.segment_prefetch_interval_ms.max(50));
    let concurrency = cfg.common.segment_prefetch_concurrency.max(1);
    log::info!(
        "[SEGMENT:PREFETCH] started: node {}, poll every {} ms, {} concurrent downloads",
        LOCAL_NODE.name,
        interval.as_millis(),
        concurrency
    );
    let mut newest_id = 0i64;
    // Ids already handled within the re-read margin.
    let mut handled: HashSet<i64> = HashSet::new();
    let summary = Arc::new(Summary::default());
    let mut summary_started = Instant::now();
    // Non-blocking worker pool: spawning each prefetch under a bounded
    // semaphore guarantees that one slow/stalled S3 GET never freezes the poll
    // loop or delays prefetching newer segments.
    let permits = Arc::new(Semaphore::new(concurrency));
    while !is_offline() {
        let poll_started = Instant::now();
        let after_id = newest_id.saturating_sub(REREAD_IDS).max(0);
        summary.polls.fetch_add(1, Ordering::Relaxed);
        let mut page_full = false;
        match wal_segments::list_unbuilt_prefetch_after(after_id, PAGE_ROWS).await {
            Ok(metas) => {
                page_full = metas.len() == PAGE_ROWS;
                let mut mine = Vec::new();
                for meta in metas {
                    newest_id = newest_id.max(meta.id);
                    if !handled.insert(meta.id) {
                        continue;
                    }
                    summary.listed.fetch_add(1, Ordering::Relaxed);
                    if is_assigned_to_local_node(meta.id).await {
                        mine.push(meta);
                    }
                }
                let floor = newest_id.saturating_sub(REREAD_IDS);
                handled.retain(|id| *id > floor);
                summary.owned.fetch_add(mine.len() as u64, Ordering::Relaxed);
                dispatch_downloads(mine, &permits, &summary);
            }
            Err(e) => {
                summary.poll_errors.fetch_add(1, Ordering::Relaxed);
                log::warn!(
                    "[SEGMENT:PREFETCH] listing unbuilt segments after id {after_id} failed: {e}"
                );
            }
        }
        if summary_started.elapsed() >= SUMMARY_INTERVAL {
            let (
                polls,
                poll_errors,
                listed,
                owned,
                downloaded,
                downloaded_bytes,
                already_cached,
                failed,
                dropped,
            ) = summary.swap_snapshot();
            log::info!(
                "[SEGMENT:PREFETCH] last {} s: polls {} ({} failed), new segments {}, assigned here {}, downloaded {} ({} bytes), already cached {}, download failures {}, skipped_busy {}",
                summary_started.elapsed().as_secs(),
                polls,
                poll_errors,
                listed,
                owned,
                downloaded,
                downloaded_bytes,
                already_cached,
                failed,
                dropped,
            );
            summary_started = Instant::now();
        }
        if !page_full {
            tokio::time::sleep(interval.saturating_sub(poll_started.elapsed())).await;
        }
    }
}

fn dispatch_downloads(
    metas: Vec<SegmentPrefetchMeta>,
    permits: &Arc<Semaphore>,
    summary: &Arc<Summary>,
) {
    // Prefer newest segments first when slots are tight; older ones are closer
    // to being built and retired.
    for meta in metas.into_iter().rev() {
        let Ok(permit) = Arc::clone(permits).try_acquire_owned() else {
            // Prefetch is purely opportunistic; if all slots are busy with
            // slower downloads, skip instead of blocking the poll loop.
            summary.dropped_backpressure.fetch_add(1, Ordering::Relaxed);
            continue;
        };
        let summary = Arc::clone(summary);
        tokio::spawn(async move {
            let _permit = permit;
            match super::segments_scan::prefetch_segment(&meta).await {
                Ok(true) => {
                    summary.downloaded.fetch_add(1, Ordering::Relaxed);
                    summary
                        .downloaded_bytes
                        .fetch_add(u64::try_from(meta.size).unwrap_or(0), Ordering::Relaxed);
                }
                Ok(false) => {
                    summary.already_cached.fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => {
                    // The query path fetches it on demand; nothing to retry here.
                    summary.failed.fetch_add(1, Ordering::Relaxed);
                    log::warn!(
                        "[SEGMENT:PREFETCH] segment {} (id {}) not prefetched: {e}",
                        meta.object_key,
                        meta.id
                    );
                }
            }
        });
    }
}

/// Whether the leader's `file_hash` partitioning sends this segment to this
/// node when every online querier of the group takes part in the query. The
/// key is the pseudo file id the leader hashes (the negated segment id).
async fn is_assigned_to_local_node(segment_id: i64) -> bool {
    let key = segment_id.wrapping_neg().to_string();
    for group in [RoleGroup::Interactive, RoleGroup::Background] {
        let node = cluster::get_node_from_consistent_hash(&key, &Role::Querier, Some(group)).await;
        if node.as_deref() == Some(LOCAL_NODE.name.as_str()) {
            return true;
        }
    }
    false
}
