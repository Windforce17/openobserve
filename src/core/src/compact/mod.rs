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

use std::sync::{
    LazyLock,
    atomic::{AtomicI64, Ordering},
};

use chrono::{DateTime, Datelike, Duration, TimeZone, Timelike, Utc};
use config::{
    COMPACT_OLD_DATA_STREAM_SET, RwAHashMap,
    cluster::{LOCAL_NODE, is_offline},
    get_config,
    meta::{
        cluster::{CompactionJobType, Role},
        stream::{ALL_STREAM_TYPES, PartitionTimeLevel, StreamType},
    },
    utils::time::now_micros,
};
use hashbrown::HashSet;
use infra::{
    cluster::get_node_from_consistent_hash,
    file_list::{self as infra_file_list, FileListJobOrder, FileListJobStatus, MergeJobRecord},
    schema::{get_partition_time_level, get_settings},
};
#[cfg(feature = "enterprise")]
use o2_enterprise::enterprise::common::downsampling::get_matching_downsampling_rules;

use crate::service::db;

pub mod bloom;
pub mod deleted;
pub(crate) mod download_budget;
pub mod dump;
pub mod incremental;
mod index_coverage;
pub mod merge;
pub mod retention;
pub mod segments_sweep;
pub mod stats;
pub mod worker;

/// Per-stream clean-state tracker for the 60s `CompactionJobType::Debt` sweep.
///
/// A stream with 0 standing debt and no file updates for longer than the
/// open-hour settle window (`3 * max_file_retention_time + 1h`) is skipped on
/// intermediate 60s ticks until either `file_list::get_updated_streams` reports
/// a new write for it or the periodic safety refresh (`max(old_data_interval, 600s)`)
/// elapses. On any error fetching updated streams, the pass fails open and
/// sweeps every owned stream.
#[derive(Clone, Copy, Debug)]
struct DebtStreamState {
    clean_at: i64,
    last_activity_at: i64,
}

static DEBT_SWEEP_STATE: LazyLock<RwAHashMap<String, DebtStreamState>> =
    LazyLock::new(Default::default);
static DEBT_LAST_POLL_TS: AtomicI64 = AtomicI64::new(0);
/// Minimum number of clean-idle owned streams required before issuing a global
/// `file_list::get_updated_streams` probe across all daily partitions. Below
/// this threshold sweeping the few owned streams directly is cheaper.
const DEBT_SKIP_MIN_CANDIDATES: usize = 5;

/// Decide whether a stream can safely skip `query_old_data_hours` on this Debt
/// sweep tick. Pure helper so boundary conditions are unit-testable.
fn should_skip_clean_debt_stream(
    state: Option<DebtStreamState>,
    is_recently_updated: bool,
    now: i64,
    settle_cooldown_micros: i64,
    safety_refresh_micros: i64,
) -> bool {
    if is_recently_updated {
        return false;
    }
    let Some(state) = state else {
        return false;
    };
    if state.clean_at <= 0 {
        return false;
    }
    // Never skip a stream whose recent activity could still be crossing the
    // open-hour settle boundary into the debt window.
    if state.last_activity_at > 0 && now.saturating_sub(state.last_activity_at) < settle_cooldown_micros
    {
        return false;
    }
    now.saturating_sub(state.clean_at) < safety_refresh_micros
}

/// Generate day-granularity retention delete jobs from the stream retention
/// settings (`/compact/delete/` markers). Expensive: scans every stream's
/// `get_min_date` — hourly is the right cadence (`data_retention_interval`).
/// The pending markers themselves are executed by [`run_retention`] on the
/// compact interval: a deleted stream blocks re-creation until its marker
/// is consumed, so executing hourly stretched that window to a full hour.
pub async fn run_generate_retention_job() -> Result<(), anyhow::Error> {
    retention::generate_jobs().await
}

/// Execute pending delete jobs — both retention markers and whole-stream
/// deletions (`retention=all`). Scheduled on the compact interval so a
/// deleted stream can be re-created/re-ingested within seconds.
pub async fn run_retention() -> Result<(), anyhow::Error> {
    let jobs = db::compact::retention::list().await?;
    for job in jobs {
        let columns = job.split('/').collect::<Vec<&str>>();
        let org_id = columns[0];
        let stream_type = StreamType::from(columns[1]);
        let stream_name = columns[2];
        let retention = columns[3];

        // here we use job to get the compactor node, so that we can use different compactor for
        // different job of same stream
        let Some(node_name) = get_node_from_consistent_hash(&job, &Role::Compactor, None).await
        else {
            continue; // no compactor node
        };
        if LOCAL_NODE.name.ne(&node_name) {
            continue; // not this node
        }

        let ret = if retention.eq("all") {
            retention::delete_all(org_id, stream_type, stream_name).await
        } else {
            let date_range = retention.split(',').collect::<Vec<&str>>();
            retention::delete_by_date(
                org_id,
                stream_type,
                stream_name,
                (date_range[0], date_range[1]),
            )
            .await
            .map_err(|e| {
                log::error!(
                    "[COMPACTOR] delete: delete [{org_id}/{stream_type}/{stream_name}] error: {e}"
                );
                e
            })
        };

        if let Err(e) = ret {
            log::error!(
                "[COMPACTOR] delete: delete [{org_id}/{stream_type}/{stream_name}] error: {e}"
            );
        }
    }

    Ok(())
}

/// Generate job for compactor
pub async fn run_generate_job(job_type: CompactionJobType) -> Result<(), anyhow::Error> {
    // M29 debt-sweep tally: hours with standing merge debt across all owned
    // streams this pass — ONE info line per pass (house log discipline),
    // per-hour detail stays at debug in the generator.
    let mut debt_hours = 0usize;
    let mut debt_skipped = 0usize;
    let cfg = get_config();
    let debt_now = now_micros();
    let settle_cooldown_micros = (cfg.limit.max_file_retention_time as i64)
        .saturating_mul(3)
        .saturating_add(3600)
        .saturating_mul(1_000_000);
    let safety_refresh_micros = cfg.compact.old_data_interval.max(600) as i64 * 1_000_000;
    let mut debt_owned_streams: Vec<(String, StreamType, String, String)> = Vec::new();
    let orgs = db::schema::list_organizations_from_cache().await;
    for org_id in orgs {
        if is_offline() {
            break;
        }
        // check backlist
        if !db::file_list::BLOCKED_ORGS.is_empty() && db::file_list::BLOCKED_ORGS.contains(&org_id)
        {
            continue;
        }
        for stream_type in ALL_STREAM_TYPES {
            let streams = db::schema::list_streams_from_cache(&org_id, stream_type).await;
            for stream_name in streams {
                let Some(node_name) =
                    get_node_from_consistent_hash(&stream_name, &Role::Compactor, None).await
                else {
                    continue; // no compactor node
                };
                if LOCAL_NODE.name.ne(&node_name) {
                    // This needs to be done in the case when there is a new node in the cluster
                    // This will change the node that holds the stream
                    // In case this node holds the stream, we release it for the designated node
                    if let Some((offset, _)) = db::compact::files::get_offset_from_cache(
                        &org_id,
                        stream_type,
                        &stream_name,
                    )
                    .await
                    {
                        // release the stream
                        db::compact::files::set_offset(
                            &org_id,
                            stream_type,
                            &stream_name,
                            offset,
                            None,
                        )
                        .await?;
                    }
                    continue; // not this node
                }

                // check if we are allowed to merge or just skip
                if db::compact::retention::is_deleting_stream(
                    &org_id,
                    stream_type,
                    &stream_name,
                    None,
                ) {
                    log::warn!(
                        "[COMPACTOR] the stream [{}/{}/{}] is deleting, just skip",
                        org_id,
                        stream_type,
                        stream_name,
                    );
                    continue;
                }

                match job_type {
                    CompactionJobType::Current => {
                        if let Err(e) =
                            merge::generate_job_by_stream(&org_id, stream_type, &stream_name).await
                        {
                            log::error!(
                                "[COMPACTOR] generate_job_by_stream [{org_id}/{stream_type}/{stream_name}] error: {e}"
                            );
                        }
                    }
                    CompactionJobType::Historical => {
                        if !COMPACT_OLD_DATA_STREAM_SET.is_empty()
                            && !COMPACT_OLD_DATA_STREAM_SET.contains(&stream_name)
                        {
                            continue;
                        }
                        if let Err(e) = merge::generate_old_data_job_by_stream(
                            &org_id,
                            stream_type,
                            &stream_name,
                        )
                        .await
                        {
                            log::error!(
                                "[COMPACTOR] generate_old_data_job_by_stream [{org_id}/{stream_type}/{stream_name}] error: {e}"
                            );
                        }
                    }
                    CompactionJobType::Debt => {
                        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
                        debt_owned_streams.push((org_id.clone(), stream_type, stream_name, stream_key));
                    }
                }
            }
        }
    }

    if matches!(job_type, CompactionJobType::Debt) {
        let owned_keys: HashSet<&str> = debt_owned_streams
            .iter()
            .map(|(_, _, _, key)| key.as_str())
            .collect();
        // Prune deleted or rehashed streams so DEBT_SWEEP_STATE stays bounded.
        let skippable_candidates = {
            let mut state_map = DEBT_SWEEP_STATE.write().await;
            state_map.retain(|k, _| owned_keys.contains(k.as_str()));
            debt_owned_streams
                .iter()
                .filter(|(_, _, _, key)| {
                    should_skip_clean_debt_stream(
                        state_map.get(key).copied(),
                        false,
                        debt_now,
                        settle_cooldown_micros,
                        safety_refresh_micros,
                    )
                })
                .count()
        };
        // Only pay the partition-wide `get_updated_streams` query when enough
        // owned streams are actually eligible to be skipped. Fail open (`None`)
        // on query error so no stream is ever starved.
        let debt_updated_streams: Option<HashSet<String>> =
            if skippable_candidates >= DEBT_SKIP_MIN_CANDIDATES {
                let prev = DEBT_LAST_POLL_TS.load(Ordering::Relaxed);
                let lookback_start = if prev == 0 {
                    debt_now.saturating_sub(settle_cooldown_micros)
                } else {
                    // Overlap by 60s to tolerate clock skew / commit visibility lag.
                    prev.saturating_sub(60_000_000)
                };
                match infra_file_list::get_updated_streams((lookback_start, debt_now)).await {
                    Ok(streams) => {
                        DEBT_LAST_POLL_TS.store(debt_now, Ordering::Relaxed);
                        Some(streams.into_iter().collect())
                    }
                    Err(e) => {
                        log::warn!(
                            "[COMPACTOR] merge-debt get_updated_streams failed, sweeping all owned streams: {e}"
                        );
                        None
                    }
                }
            } else {
                // Leave DEBT_LAST_POLL_TS untouched so the first tick that
                // crosses DEBT_SKIP_MIN_CANDIDATES looks back the full settle
                // cooldown and catches pre-restart writes still settling.
                None
            };
        for (org_id, stream_type, stream_name, stream_key) in &debt_owned_streams {
            if is_offline() {
                break;
            }
            let updated_in_window = debt_updated_streams
                .as_ref()
                .is_some_and(|set| set.contains(stream_key));
            if debt_updated_streams.is_some() {
                let state = DEBT_SWEEP_STATE.read().await.get(stream_key).copied();
                if should_skip_clean_debt_stream(
                    state,
                    updated_in_window,
                    debt_now,
                    settle_cooldown_micros,
                    safety_refresh_micros,
                ) {
                    debt_skipped += 1;
                    continue;
                }
            }
            match merge::generate_merge_debt_job_by_stream_checked(
                org_id,
                *stream_type,
                stream_name,
            )
            .await
            {
                Ok(Some(n)) => {
                    debt_hours += n;
                    let mut state_map = DEBT_SWEEP_STATE.write().await;
                    let prev_state = state_map.get(stream_key).copied();
                    let prev_activity = prev_state.map(|s| s.last_activity_at).unwrap_or(0);
                    // If this stream is newly owned while DEBT_LAST_POLL_TS only
                    // looked back 60s (not a full settle cooldown), guard it for
                    // one settle window so a recently written open hour cannot be
                    // skipped on the very next tick.
                    let newly_owned_under_short_poll =
                        prev_state.is_none() && debt_updated_streams.is_some();
                    let last_activity_at =
                        if updated_in_window || n > 0 || newly_owned_under_short_poll {
                        debt_now
                    } else {
                        prev_activity
                    };
                    // Only advance clean_at when we either checked updates or swept directly
                    // with 0 debt and no known recent activity.
                    let clean_at = if n == 0 { debt_now } else { 0 };
                    state_map.insert(
                        stream_key.clone(),
                        DebtStreamState {
                            clean_at,
                            last_activity_at,
                        },
                    );
                }
                Ok(None) => {
                    // Skipped because another live compactor still owns the compact offset;
                    // do not mark clean so we recheck once ownership transfers.
                }
                Err(e) => {
                    log::error!(
                        "[COMPACTOR] generate_merge_debt_job_by_stream [{org_id}/{stream_type}/{stream_name}] error: {e}"
                    );
                }
            }
        }
    }

    if debt_hours > 0 || debt_skipped > 0 {
        log::info!(
            "[COMPACTOR] merge-debt sweep: {debt_hours} hours enqueued/refreshed ({debt_skipped} clean inactive streams skipped)"
        );
    }

    Ok(())
}

/// Generate downsampling job for Metrics
#[cfg(feature = "enterprise")]
pub async fn run_generate_downsampling_job() -> Result<(), anyhow::Error> {
    let orgs = db::schema::list_organizations_from_cache().await;
    for org_id in orgs {
        // check backlist
        if !db::file_list::BLOCKED_ORGS.is_empty() && db::file_list::BLOCKED_ORGS.contains(&org_id)
        {
            continue;
        }
        let stream_type = StreamType::Metrics;
        let streams = db::schema::list_streams_from_cache(&org_id, stream_type).await;
        for stream_name in streams {
            let Some(node_name) =
                get_node_from_consistent_hash(&stream_name, &Role::Compactor, None).await
            else {
                continue; // no compactor node
            };
            let downsampling_rules = get_matching_downsampling_rules(&stream_name);
            for rule in downsampling_rules {
                if LOCAL_NODE.name.ne(&node_name) {
                    // Check if this node holds the stream
                    if let Some((offset, _)) = db::compact::downsampling::get_offset_from_cache(
                        &org_id,
                        stream_type,
                        &stream_name,
                        (rule.offset, rule.step),
                    )
                    .await
                    {
                        // release the stream
                        db::compact::downsampling::set_offset(
                            &org_id,
                            stream_type,
                            &stream_name,
                            (rule.offset, rule.step),
                            offset,
                            None,
                        )
                        .await?;
                    }
                    continue; // not this node
                }

                // check if we are allowed to merge or just skip
                if db::compact::retention::is_deleting_stream(
                    &org_id,
                    stream_type,
                    &stream_name,
                    None,
                ) {
                    log::warn!(
                        "[DOWNSAMPLING] the stream [{org_id}/{stream_type}/{stream_name}] is deleting, just skip",
                    );
                    continue;
                }

                if let Err(e) = merge::generate_downsampling_job_by_stream_and_rule(
                    &org_id,
                    stream_type,
                    &stream_name,
                    (rule.offset, rule.step),
                )
                .await
                {
                    log::error!(
                        "[DOWNSAMPLING] generate_downsampling_job_by_stream_and_rule [{org_id}/{stream_type}/{stream_name}] rule: {rule:?} error: {e}"
                    );
                }
            }
        }
    }

    Ok(())
}

const HOUR_MICROS: i64 = 3_600_000_000;

pub fn live_claim_floor(now_micros: i64, lookback_hours: i64) -> i64 {
    let current_hour = now_micros.div_euclid(HOUR_MICROS) * HOUR_MICROS;
    current_hour.saturating_sub(lookback_hours.max(1).saturating_mul(HOUR_MICROS))
}

/// A scheduler lane's database view. When recent-history compaction is
/// enabled, callers use shared hour boundaries so all claim sets are disjoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeLane {
    /// All pending jobs, oldest enqueue first.
    All,
    /// Jobs strictly before the recent-history floor: oldest enqueue/requeue
    /// first, or newest hour first under `ZO_COMPACT_BACKLOG_NEWEST_FIRST`.
    Backlog { before: i64 },
    /// Closed historical jobs in `[from, before)`, oldest enqueue/requeue first.
    Recent { from: i64, before: i64 },
    /// Hot jobs at or after the live floor, newest offset first.
    Live { from: i64 },
}

impl MergeLane {
    fn claim_spec(self) -> (FileListJobOrder, Option<i64>, Option<i64>, &'static str) {
        match self {
            Self::All => (FileListJobOrder::EnqueueOldest, None, None, "all"),
            Self::Backlog { before } => (
                if get_config().compact.backlog_newest_first {
                    FileListJobOrder::OffsetNewest
                } else {
                    FileListJobOrder::EnqueueOldest
                },
                None,
                Some(before),
                "backlog",
            ),
            Self::Recent { from, before } => (
                FileListJobOrder::EnqueueOldest,
                Some(from),
                Some(before),
                "recent",
            ),
            Self::Live { from } => (FileListJobOrder::OffsetNewest, Some(from), None, "live"),
        }
    }
}

async fn transition_claim(
    job: &MergeJobRecord,
    cancel: &worker::MergeCancellation,
    done: bool,
    outcome: &'static str,
) {
    let result = if done {
        infra_file_list::set_job_done_owned(job.id, &LOCAL_NODE.uuid, job.lease_generation).await
    } else {
        infra_file_list::set_job_pending_owned(job.id, &LOCAL_NODE.uuid, job.lease_generation).await
    };
    match result {
        Ok(true) => log::info!(
            "[COMPACTOR] merge claim completed job_id={} generation={} outcome={outcome}",
            job.id,
            job.lease_generation,
        ),
        Ok(false) => {
            cancel.cancel();
            log::warn!(
                "[COMPACTOR] merge claim transition missed ownership job_id={} generation={} outcome={outcome}",
                job.id,
                job.lease_generation,
            );
        }
        Err(e) => log::error!(
            "[COMPACTOR] merge claim transition failed job_id={} generation={} outcome={outcome}: {e}",
            job.id,
            job.lease_generation,
        ),
    }
}

/// Claim and dispatch compaction work for one scheduler lane.
///
/// Shared lane admissions are reserved before the database claim and moved
/// one-for-one into non-cloneable `MergeJob`s. The claim ceiling remains the
/// configured batch size, additionally bounded by merge-worker count and
/// currently-free physical capacity.
pub async fn run_merge(
    scheduler: &worker::LaneSchedulerHandle,
    lane: MergeLane,
) -> Result<usize, anyhow::Error> {
    if is_offline() {
        return Ok(0);
    }
    let cfg = get_config();
    debug_assert_eq!(
        scheduler.lane(),
        match lane {
            MergeLane::All | MergeLane::Backlog { .. } => worker::MergeAdmissionLane::Backlog,
            MergeLane::Recent { .. } => worker::MergeAdmissionLane::Recent,
            MergeLane::Live { .. } => worker::MergeAdmissionLane::Hot,
        }
    );
    let batch_limit = usize::try_from(cfg.compact.batch_size.max(0)).unwrap_or(usize::MAX);
    let reserve_limit = batch_limit.min(cfg.limit.file_merge_thread_num.max(1));
    let permits = scheduler.reserve(reserve_limit);
    if permits.is_empty() {
        log::debug!(
            "[COMPACTOR] merge claim skipped lane={} active_slots={} free_slots=0",
            lane.claim_spec().3,
            scheduler.capacity(),
        );
        return Ok(0);
    }

    let (order, min_offsets, max_offsets, lane_name) = lane.claim_spec();
    let claim_limit = permits.len() as i64;
    let jobs = match infra_file_list::get_pending_jobs(
        &LOCAL_NODE.uuid,
        claim_limit,
        order,
        min_offsets,
        max_offsets,
    )
    .await
    {
        Ok(jobs) => jobs,
        Err(e) => {
            drop(permits);
            return Err(e.into());
        }
    };
    log::info!(
        "[COMPACTOR] merge claim lane={lane_name} requested={claim_limit} claimed={} active_slots={} free_slots={}",
        jobs.len(),
        scheduler.capacity().saturating_sub(scheduler.free_slots()),
        scheduler.free_slots(),
    );
    if jobs.len() < permits.len() {
        scheduler.set_exhausted();
    }
    if jobs.is_empty() {
        return Ok(0);
    }
    if is_offline() {
        let cancel = worker::MergeCancellation::default();
        for job in jobs {
            transition_claim(&job, &cancel, false, "shutdown_before_dispatch").await;
        }
        return Ok(0);
    }
    let mut dispatched_count = 0usize;

    let ttl = std::cmp::max(60, cfg.compact.job_run_timeout / 4) as u64;
    let now = config::utils::time::now();
    let data_lifecycle_end = now - Duration::try_days(cfg.compact.data_retention_days).unwrap();
    let mut permits = permits.into_iter();
    let mut claimed_jobs = Vec::with_capacity(jobs.len());
    let mut overflow = Vec::new();

    // Start every heartbeat immediately after the claim, before any one
    // record can block on schema/settings/ownership lookups.
    for job in jobs {
        let Some(permit) = permits.next() else {
            overflow.push(job);
            continue;
        };
        let cancel = worker::MergeCancellation::default();
        let lease = worker::JobLeaseGuard::spawn(
            job.id,
            LOCAL_NODE.uuid.clone(),
            job.lease_generation,
            FileListJobStatus::Running,
            ttl,
            cfg.compact.job_run_timeout.max(1) as u64,
            cancel.clone(),
        );
        claimed_jobs.push((job, permit, cancel, lease));
    }
    for job in overflow {
        // Defensive only: the storage API is required to honor `limit`.
        // Never retain an unreserved claim if an implementation regresses.
        let cancel = worker::MergeCancellation::default();
        transition_claim(&job, &cancel, false, "claim_overflow").await;
    }

    for (job, permit, cancel, lease) in claimed_jobs {
        if job.offsets == 0 {
            log::error!(
                "[COMPACTOR] merge job has invalid offset job_id={} generation={}",
                job.id,
                job.lease_generation,
            );
            drop(lease);
            transition_claim(&job, &cancel, true, "invalid_offset").await;
            continue;
        }
        let columns = job.stream.split('/').collect::<Vec<&str>>();
        if columns.len() != 3 {
            log::error!(
                "[COMPACTOR] merge job has invalid stream key job_id={} generation={}",
                job.id,
                job.lease_generation,
            );
            drop(lease);
            transition_claim(&job, &cancel, true, "invalid_stream").await;
            continue;
        }
        let org_id = columns[0].to_string();
        let stream_type = StreamType::from(columns[1]);
        let stream_name = columns[2].to_string();
        let stream_settings = get_settings(&org_id, &stream_name, stream_type)
            .await
            .unwrap_or_default();
        if cancel.is_cancelled() {
            log::warn!(
                "[COMPACTOR] merge claim cancelled before dispatch job_id={} generation={}",
                job.id,
                job.lease_generation,
            );
            drop(lease);
            transition_claim(&job, &cancel, false, "cancelled_before_dispatch").await;
            continue;
        }
        let partition_time_level = get_partition_time_level(stream_type);
        let stream_data_retention_end = if stream_settings.data_retention > 0 {
            now - Duration::try_days(stream_settings.data_retention).unwrap()
        } else {
            data_lifecycle_end
        };
        if job.offsets <= stream_data_retention_end.timestamp_micros() {
            drop(lease);
            transition_claim(&job, &cancel, true, "retention_skip").await;
            continue;
        }
        if db::compact::retention::is_deleting_stream(&org_id, stream_type, &stream_name, None) {
            drop(lease);
            transition_claim(&job, &cancel, true, "deleting_stream").await;
            continue;
        }

        let mut stream_locked = false;
        if partition_time_level == PartitionTimeLevel::Daily {
            let Some(node_name) =
                get_node_from_consistent_hash(&stream_name, &Role::Compactor, None).await
            else {
                drop(lease);
                transition_claim(&job, &cancel, false, "no_daily_owner").await;
                continue;
            };
            if LOCAL_NODE.name.ne(&node_name) {
                drop(lease);
                transition_claim(&job, &cancel, false, "daily_owner_reject").await;
                continue;
            }
            if db::compact::stream::is_running(&job.stream) {
                drop(lease);
                transition_claim(&job, &cancel, false, "stream_busy").await;
                continue;
            }
            db::compact::stream::set_running(&job.stream);
            stream_locked = true;
        }

        if cancel.is_cancelled() {
            if stream_locked {
                db::compact::stream::clear_running(&job.stream);
            }
            drop(lease);
            transition_claim(&job, &cancel, false, "cancelled_before_dispatch").await;
            continue;
        }
        let merge_job = worker::MergeJob::new(
            org_id,
            stream_type,
            stream_name,
            job.id,
            job.offsets,
            job.lease_generation,
            cancel.clone(),
            lease,
            permit,
        );
        if let Err(e) = scheduler.send(merge_job).await {
            let unsent = e.0;
            log::error!(
                "[COMPACTOR] merge dispatch failed job_id={} generation={}",
                unsent.job_id,
                unsent.lease_generation,
            );
            if stream_locked {
                db::compact::stream::clear_running(&job.stream);
            }
            drop(unsent.lease);
            transition_claim(&job, &cancel, false, "send_failure").await;
        } else {
            dispatched_count += 1;
        }
    }

    Ok(dispatched_count)
}

/// compactor delay delete files run steps:
/// 1. get pending deleted files from file_list_deleted table, created_at > 2 hours
/// 2. delete files from storage
pub async fn run_delay_deletion() -> Result<(), anyhow::Error> {
    let now = Utc::now();
    let time_max =
        now - Duration::try_hours(get_config().compact.delete_files_delay_hours).unwrap();
    let time_max = Utc
        .with_ymd_and_hms(
            time_max.year(),
            time_max.month(),
            time_max.day(),
            time_max.hour(),
            0,
            0,
        )
        .unwrap();
    let time_max = time_max.timestamp_micros();
    let orgs = db::schema::list_organizations_from_cache().await;
    for org_id in orgs {
        loop {
            match deleted::delete(&org_id, time_max).await {
                Ok(affected) => {
                    if affected == 0 {
                        break;
                    }
                    log::debug!("[COMPACTOR] deleted from file_list_deleted {affected} files");
                }
                Err(e) => {
                    log::error!("[COMPACTOR] delete files error: {e}");
                    break;
                }
            };
            tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
        }

        // update offset
        db::compact::organization::set_offset(
            &org_id,
            "file_list_deleted",
            time_max,
            Some(&LOCAL_NODE.uuid.clone()),
        )
        .await?;
    }

    Ok(())
}

pub(crate) fn is_past_hour(offset: i64) -> bool {
    let time_now: DateTime<Utc> = Utc::now();
    let time_now_hour = Utc
        .with_ymd_and_hms(
            time_now.year(),
            time_now.month(),
            time_now.day(),
            time_now.hour(),
            0,
            0,
        )
        .unwrap()
        .timestamp_micros();
    // must wait for at least 3 * max_file_retention_time
    // -- first period: the last hour local file upload to storage, write file list
    // -- second period, the last hour file list upload to storage
    // -- third period, we can do the merge, so, at least 3 times of
    // max_file_retention_time
    offset < time_now_hour
        && time_now.timestamp_micros() - offset
            > Duration::try_seconds(get_config().limit.max_file_retention_time as i64)
                .unwrap()
                .num_microseconds()
                .unwrap()
                * 3
}

#[cfg(test)]
mod merge_lane_tests {
    use super::*;

    #[test]
    fn live_recent_and_backlog_claim_windows_are_disjoint() {
        let recent_floor = 1_725_000_000_000_000;
        let live_floor = recent_floor + 22 * HOUR_MICROS;
        let backlog = MergeLane::Backlog {
            before: recent_floor,
        }
        .claim_spec();
        let recent = MergeLane::Recent {
            from: recent_floor,
            before: live_floor,
        }
        .claim_spec();
        let live = MergeLane::Live { from: live_floor }.claim_spec();

        assert_eq!(
            backlog,
            (
                FileListJobOrder::EnqueueOldest,
                None,
                Some(recent_floor),
                "backlog",
            )
        );
        assert_eq!(
            recent,
            (
                FileListJobOrder::EnqueueOldest,
                Some(recent_floor),
                Some(live_floor),
                "recent",
            )
        );
        assert_eq!(
            live,
            (
                FileListJobOrder::OffsetNewest,
                Some(live_floor),
                None,
                "live",
            )
        );
    }

    #[test]
    fn live_claim_floor_is_hour_aligned() {
        let now = 10 * HOUR_MICROS + HOUR_MICROS / 2;
        assert_eq!(live_claim_floor(now, 2), 8 * HOUR_MICROS);
        assert_eq!(live_claim_floor(now, 0), 9 * HOUR_MICROS);
    }

    #[test]
    fn clean_debt_stream_skip_respects_updates_settle_cooldown_and_safety_refresh() {
        let now = 10_000_000_000_000_i64;
        let settle = 5_400_000_000_i64; // 90 min
        let refresh = 600_000_000_i64; // 10 min

        // Never swept -> must sweep
        assert!(!should_skip_clean_debt_stream(
            None, false, now, settle, refresh
        ));

        // Clean and idle beyond settle cooldown, within safety refresh -> skip
        let clean_idle = Some(DebtStreamState {
            clean_at: now - 60_000_000,
            last_activity_at: now - settle - 1,
        });
        assert!(should_skip_clean_debt_stream(
            clean_idle, false, now, settle, refresh
        ));

        // Clean stream with a fresh file update -> must sweep immediately
        assert!(!should_skip_clean_debt_stream(
            clean_idle, true, now, settle, refresh
        ));

        // Clean stream whose recent write is still inside settle cooldown -> must sweep
        // so newly closed hours exiting the settle margin are never missed
        let settling = Some(DebtStreamState {
            clean_at: now - 60_000_000,
            last_activity_at: now - settle + 60_000_000,
        });
        assert!(!should_skip_clean_debt_stream(
            settling, false, now, settle, refresh
        ));

        // Safety refresh interval elapsed -> must re-sweep
        let stale_clean = Some(DebtStreamState {
            clean_at: now - refresh,
            last_activity_at: 0,
        });
        assert!(!should_skip_clean_debt_stream(
            stale_clean,
            false,
            now,
            settle,
            refresh
        ));
    }

    #[tokio::test]
    async fn run_merge_skips_claim_when_node_is_offline() {
        use config::cluster::LOCAL_NODE_STATUS;
        use config::meta::cluster::NodeStatus;
        use std::sync::atomic::Ordering;

        let _guard = jobs_test_support::setup().await;
        let run = config::utils::time::now_micros();
        let org = format!("offorg{run}");
        let stream = format!("offstream{run}");
        let job_id = jobs_test_support::retry_busy("add_job", || {
            infra_file_list::add_job(&org, StreamType::Logs, &stream, run)
        })
        .await;
        assert!(job_id > 0);

        struct OfflineGuard(i32);
        impl Drop for OfflineGuard {
            fn drop(&mut self) {
                LOCAL_NODE_STATUS.store(self.0, Ordering::SeqCst);
            }
        }
        let prev = LOCAL_NODE_STATUS.swap(NodeStatus::Offline as i32, Ordering::SeqCst);
        let _restore = OfflineGuard(prev);

        let (worker_tx, _worker_rx) = tokio::sync::mpsc::channel(4);
        let scheduler = worker::JobScheduler::new(4, worker_tx);
        let handle = scheduler.handle();
        assert_eq!(handle.free_slots(), 4);

        let dispatched = run_merge(&handle, MergeLane::All)
            .await
            .expect("run_merge should succeed cleanly when offline");
        assert_eq!(dispatched, 0, "offline compactor must dispatch zero jobs");
        assert_eq!(
            handle.free_slots(),
            4,
            "offline compactor must not retain any scheduler permits"
        );

        // Restore online status and confirm the pending job was never claimed/orphaned.
        drop(_restore);
        let claimed = jobs_test_support::retry_busy("get_pending_jobs", || {
            infra_file_list::get_pending_jobs(
                &LOCAL_NODE.uuid,
                16,
                FileListJobOrder::OffsetNewest,
                Some(run),
                Some(run + 1),
            )
        })
        .await;
        assert!(
            claimed.iter().any(|j| j.id == job_id),
            "pending job must remain untouched (status=Pending) while node was offline"
        );
        // Clean up the test job so subsequent tests start cleanly.
        for j in claimed {
            let _ = infra_file_list::set_job_done_owned(j.id, &LOCAL_NODE.uuid, j.lease_generation)
                .await;
        }
    }
}

/// Shared harness for compact tests that exercise process-global sqlite
/// file-list job tables. They claim/re-pend jobs table-wide, so tests across
/// modules serialize on one lock and namespace rows per run.
#[cfg(test)]
pub(crate) mod jobs_test_support {
    /// Serializes every test touching `file_list_jobs` in this crate.
    pub(crate) static FILE_LIST_JOBS_TEST_LOCK: tokio::sync::Mutex<()> =
        tokio::sync::Mutex::const_new(());

    /// Create the real file_list tables (idempotent) and take the lock.
    pub(crate) async fn setup() -> tokio::sync::MutexGuard<'static, ()> {
        let guard = FILE_LIST_JOBS_TEST_LOCK.lock().await;
        std::fs::create_dir_all(&config::get_config().common.data_db_dir)
            .expect("create data_db_dir for tests");
        infra::file_list::create_table()
            .await
            .expect("create file_list tables");
        // add_job's ON CONFLICT needs the unique (stream, offsets) index
        infra::file_list::create_table_index()
            .await
            .expect("create file_list indexes");
        guard
    }

    /// Test modules OUTSIDE this lock write to the same sqlite file through
    /// other connections (sea-orm, RO pools), so a write can still hit
    /// SQLITE_BUSY_SNAPSHOT ("database is locked") despite the RW mutex.
    /// Bounded retry on exactly that error; anything else panics with the
    /// operation name.
    pub(crate) async fn retry_busy<T, E, F, Fut>(op_name: &str, mut op: F) -> T
    where
        E: std::fmt::Display,
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        const TRIES: usize = 20;
        for attempt in 1..=TRIES {
            match op().await {
                Ok(v) => return v,
                Err(e) if e.to_string().contains("database is locked") && attempt < TRIES => {
                    tokio::time::sleep(tokio::time::Duration::from_millis(50 * attempt as u64))
                        .await;
                }
                Err(e) => panic!("{op_name} failed: {e}"),
            }
        }
        unreachable!("retry_busy returns or panics inside the loop");
    }
}
