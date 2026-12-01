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
    time::{Duration, Instant},
};

use config::{
    cluster::{LOCAL_NODE, is_offline},
    get_config,
    meta::cluster::{Role, RoleGroup},
};
use futures::StreamExt;
use infra::{
    cluster,
    wal_segments::{self, SegmentMeta},
};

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
    polls: u64,
    poll_errors: u64,
    listed: u64,
    owned: u64,
    downloaded: u64,
    downloaded_bytes: u64,
    already_cached: u64,
    failed: u64,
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
    let mut summary = Summary::default();
    let mut summary_started = Instant::now();
    while !is_offline() {
        let poll_started = Instant::now();
        let after_id = newest_id.saturating_sub(REREAD_IDS).max(0);
        summary.polls += 1;
        let mut page_full = false;
        match wal_segments::list_unbuilt_after(after_id, PAGE_ROWS).await {
            Ok(metas) => {
                page_full = metas.len() == PAGE_ROWS;
                let mut mine = Vec::new();
                for meta in metas {
                    newest_id = newest_id.max(meta.id);
                    if !handled.insert(meta.id) {
                        continue;
                    }
                    summary.listed += 1;
                    if is_assigned_to_local_node(meta.id).await {
                        mine.push(meta);
                    }
                }
                let floor = newest_id.saturating_sub(REREAD_IDS);
                handled.retain(|id| *id > floor);
                summary.owned += mine.len() as u64;
                download(mine, concurrency, &mut summary).await;
            }
            Err(e) => {
                summary.poll_errors += 1;
                log::warn!(
                    "[SEGMENT:PREFETCH] listing unbuilt segments after id {after_id} failed: {e}"
                );
            }
        }
        if summary_started.elapsed() >= SUMMARY_INTERVAL {
            log::info!(
                "[SEGMENT:PREFETCH] last {} s: polls {} ({} failed), new segments {}, assigned here {}, downloaded {} ({} bytes), already cached {}, download failures {}",
                summary_started.elapsed().as_secs(),
                summary.polls,
                summary.poll_errors,
                summary.listed,
                summary.owned,
                summary.downloaded,
                summary.downloaded_bytes,
                summary.already_cached,
                summary.failed,
            );
            summary = Summary::default();
            summary_started = Instant::now();
        }
        if !page_full {
            tokio::time::sleep(interval.saturating_sub(poll_started.elapsed())).await;
        }
    }
}

async fn download(metas: Vec<SegmentMeta>, concurrency: usize, summary: &mut Summary) {
    let mut results = futures::stream::iter(metas.into_iter().map(|meta| async move {
        let result = super::segments_scan::prefetch_segment(&meta).await;
        (meta, result)
    }))
    .buffer_unordered(concurrency);
    while let Some((meta, result)) = results.next().await {
        match result {
            Ok(true) => {
                summary.downloaded += 1;
                summary.downloaded_bytes += u64::try_from(meta.size).unwrap_or(0);
            }
            Ok(false) => summary.already_cached += 1,
            Err(e) => {
                // The query path fetches it on demand; nothing to retry here.
                summary.failed += 1;
                log::warn!(
                    "[SEGMENT:PREFETCH] segment {} (id {}) not prefetched: {e}",
                    meta.object_key,
                    meta.id
                );
            }
        }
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
