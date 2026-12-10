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

use std::sync::Arc;

use ::datafusion::{arrow::datatypes::Schema, error::DataFusionError};
use bytes::Bytes;
use chrono::{DateTime, Datelike, Duration, TimeZone, Utc};
use config::{
    FileFormat,
    cluster::LOCAL_NODE,
    compact::MergeSizeLimits,
    get_config, ider, is_local_disk_storage,
    meta::stream::{
        FileKey, FileListBookKeepMode, FileListDeleted, FileMeta, MergeStrategy,
        PartitionTimeLevel, StorageType, StreamSettings, StreamType,
    },
    metrics,
    utils::{
        parquet::read_schema_from_bytes,
        schema_ext::SchemaExt,
        time::{day_micros, hour_micros},
    },
};
use hashbrown::{HashMap, HashSet};
#[cfg(test)]
use infra::file_list::FileListJobOrder;
use infra::{
    cache::file_data,
    cluster::get_node_by_uuid,
    dist_lock,
    file_list::{self as infra_file_list, FileListJobStatus},
    runtime::DATAFUSION_RUNTIME,
    schema::{
        get_partition_time_level, get_stream_setting_bloom_filter_fields,
        get_stream_setting_fts_fields, unwrap_stream_created_at,
    },
    storage,
};
#[cfg(feature = "enterprise")]
use o2_enterprise::enterprise::common::downsampling::get_largest_downsampling_rule;
use tokio::sync::{Semaphore, mpsc};
use vortex_index::VixOutput;

use super::worker::{MergeBatch, MergeCancellation, MergeSender};
use crate::service::{
    db, file_list,
    search::datafusion::{
        exec::TableBuilder,
        merge::{self, MergeParquetResult},
    },
};

/// SPOOL-ALWAYS backstop (H3/§7): the largest merge output the buffered
/// `storage::put` arm may carry. Anything bigger streams from a spool file
/// (one multipart part's worth is "trivially small").
const BUFFERED_UPLOAD_MAX_BYTES: u64 = 16 * 1024 * 1024;
/// A single claimed hour may contain hundreds of batches. Keep only a tiny
/// window queued/running so lease loss or shutdown does not leave an hour's
/// worth of CPU work and uploads that can no longer commit.
const JOB_BATCH_IN_FLIGHT: usize = 2;

type MergeBatchOutcome = Result<(usize, Vec<FileKey>, Vec<FileKey>), anyhow::Error>;

enum MergeBatchReceive {
    Result(MergeBatchOutcome),
    Closed,
    Cancelled,
}

#[derive(Default)]
struct MergePartitionOutcome {
    /// Distinct retired `bloom_ver`s (dropping the no-bloom 0) with the
    /// `date` (`YYYY/MM/DD/HH`) hour key of the retired file — versions of
    /// different hours live in different `.bf` objects, so the date is part
    /// of the version's identity.
    orphan_blooms: Vec<(String, i64)>,
    replan_required: bool,
}

async fn receive_merge_batch_result(
    rx: &mut mpsc::Receiver<MergeBatchOutcome>,
    cancel: &MergeCancellation,
) -> MergeBatchReceive {
    tokio::select! {
        result = rx.recv() => match result {
            Some(result) => MergeBatchReceive::Result(result),
            None => MergeBatchReceive::Closed,
        },
        _ = wait_for_merge_cancellation(cancel) => MergeBatchReceive::Cancelled,
    }
}

async fn send_merge_batch(
    worker_tx: &mpsc::Sender<(MergeSender, MergeBatch)>,
    result_tx: MergeSender,
    batch: MergeBatch,
    cancel: &MergeCancellation,
) -> Result<(), anyhow::Error> {
    tokio::select! {
        biased;
        _ = wait_for_merge_cancellation(cancel) => {
            Err(anyhow::anyhow!("compaction cancelled while waiting to submit batch"))
        }
        result = worker_tx.send((result_tx, batch)) => {
            result.map_err(|e| anyhow::anyhow!("send batch to worker failed: {e}"))
        }
    }
}

/// Acquire rebuild-memory admission on Tokio's blocking pool. The gate uses
/// a cancellation-aware condvar wait; the async controller remains available
/// for lease loss and shutdown.
async fn acquire_vix_rebuild_memory(
    cancel: &MergeCancellation,
    input_original_bytes: usize,
    context: &str,
) -> Result<crate::service::vix::core_writer::VixRebuildPermit, anyhow::Error> {
    cancel.check(context)?;
    let cancellation = cancel.vix_token();
    let mut task = tokio::task::spawn_blocking(move || {
        crate::service::vix::core_writer::acquire_vix_rebuild_permit_for_size_with_cancellation(
            &cancellation,
            input_original_bytes,
        )
    });
    let result = tokio::select! {
        result = &mut task => result,
        _ = wait_for_merge_cancellation(cancel) => {
            cancel.cancel();
            task.await
        }
    };
    result?
}

/// Generate merging job by stream
/// 1. get offset from db
/// 2. check if other node is processing
/// 3. create job or return
pub async fn generate_job_by_stream(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
) -> Result<(), anyhow::Error> {
    // get last compacted offset
    let (mut offset, node) = db::compact::files::get_offset(org_id, stream_type, stream_name).await;
    if !node.is_empty() && LOCAL_NODE.uuid.ne(&node) && get_node_by_uuid(&node).await.is_some() {
        return Ok(()); // other node is processing
    }

    if node.is_empty() || LOCAL_NODE.uuid.ne(&node) {
        let lock_key = format!("/compact/merge/{org_id}/{stream_type}/{stream_name}");
        let locker = dist_lock::lock(&lock_key, 0).await?;
        // check the working node again, maybe other node locked it first
        let (offset, node) = db::compact::files::get_offset(org_id, stream_type, stream_name).await;
        if !node.is_empty() && LOCAL_NODE.uuid.ne(&node) && get_node_by_uuid(&node).await.is_some()
        {
            dist_lock::unlock(&locker).await?;
            return Ok(()); // other node is processing
        }
        // set to current node
        let ret = db::compact::files::set_offset(
            org_id,
            stream_type,
            stream_name,
            offset,
            Some(&LOCAL_NODE.uuid.clone()),
        )
        .await;
        dist_lock::unlock(&locker).await?;
        drop(locker);
        ret?;
    }

    // get schema
    let schema = infra::schema::get(org_id, stream_name, stream_type).await?;
    let stream_created = unwrap_stream_created_at(&schema).unwrap_or_default();
    if offset == 0 && stream_created > 0 {
        offset = stream_created
    } else if offset == 0 {
        return Ok(()); // no data
    }

    // format to hour with zero minutes, seconds
    let offset = offset - offset % hour_micros(1);
    if !super::is_past_hour(offset) {
        return Ok(()); // the time is future, just wait
    }

    log::debug!(
        "[COMPACTOR] generate_job_by_stream [{org_id}/{stream_type}/{stream_name}] offset: {offset}"
    );

    // generate merging job
    if let Err(e) = infra_file_list::add_job(org_id, stream_type, stream_name, offset).await {
        return Err(anyhow::anyhow!(
            "[COMPACTOR] add file_list_jobs failed: {e}"
        ));
    }

    // write new offset
    let offset = offset + hour_micros(1);
    db::compact::files::set_offset(
        org_id,
        stream_type,
        stream_name,
        offset,
        Some(&LOCAL_NODE.uuid.clone()),
    )
    .await?;

    Ok(())
}

/// Retention of `stream` in days as the merge sweeps see it: the stream's own
/// setting when set, else the global default; `None` when retention is off
/// (nothing ever expires).
fn stream_retention_days(stream_settings: &StreamSettings) -> Option<i64> {
    let days = if stream_settings.data_retention > 0 {
        stream_settings.data_retention
    } else {
        get_config().compact.data_retention_days
    };
    (days > 0).then_some(days)
}

/// The oldest closed hour still worth merging: data that retention deletes
/// within `skip_days` is gone before its merged output would serve many
/// queries, so re-merging it only costs compactor capacity
/// (`ZO_COMPACT_OLD_DATA_SKIP_EXPIRING_DAYS`). `None` when the policy is off,
/// wider than the retention itself, or the stream never expires.
fn merge_worth_floor_micros(now: i64, retention_days: Option<i64>, skip_days: i64) -> Option<i64> {
    let retention_days = retention_days?;
    if skip_days <= 0 || skip_days >= retention_days {
        return None;
    }
    let worth_days = retention_days - skip_days;
    Some(now - Duration::try_days(worth_days)?.num_microseconds()?)
}

/// Whether the closed hour starting at `offset` lies entirely below the
/// merge-worth floor (and so is skipped by the sweeps and the executor).
fn hour_below_merge_worth_floor(offset: i64, floor: Option<i64>) -> bool {
    floor.is_some_and(|floor| offset + hour_micros(1) <= floor)
}

/// Clamp a sweep window start to the merge-worth floor.
fn clamp_sweep_start(start_time: i64, now: i64, retention_days: Option<i64>) -> i64 {
    let skip_days = get_config().compact.old_data_skip_expiring_days;
    match merge_worth_floor_micros(now, retention_days, skip_days) {
        Some(floor) => start_time.max(floor),
        None => start_time,
    }
}

/// Generate merging job by stream
/// 1. get old data by hour
/// 2. check if other node is processing
/// 3. create job or return
pub async fn generate_old_data_job_by_stream(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
) -> Result<(), anyhow::Error> {
    // get last compacted offset
    let (offset, node) = db::compact::files::get_offset(org_id, stream_type, stream_name).await;
    if !node.is_empty() && LOCAL_NODE.uuid.ne(&node) && get_node_by_uuid(&node).await.is_some() {
        return Ok(()); // other node is processing
    }

    if node.is_empty() || LOCAL_NODE.uuid.ne(&node) {
        let lock_key = format!("/compact/merge/{org_id}/{stream_type}/{stream_name}");
        let locker = dist_lock::lock(&lock_key, 0).await?;
        // check the working node again, maybe other node locked it first
        let (offset, node) = db::compact::files::get_offset(org_id, stream_type, stream_name).await;
        if !node.is_empty() && LOCAL_NODE.uuid.ne(&node) && get_node_by_uuid(&node).await.is_some()
        {
            dist_lock::unlock(&locker).await?;
            return Ok(()); // other node is processing
        }
        // set to current node
        let ret = db::compact::files::set_offset(
            org_id,
            stream_type,
            stream_name,
            offset,
            Some(&LOCAL_NODE.uuid.clone()),
        )
        .await;
        dist_lock::unlock(&locker).await?;
        drop(locker);
        ret?;
    }

    if offset == 0 {
        return Ok(()); // no data
    }

    let cfg = get_config();
    let stream_settings = infra::schema::get_settings(org_id, stream_name, stream_type)
        .await
        .unwrap_or_default();
    let mut stream_data_retention_days = cfg.compact.data_retention_days;
    if stream_settings.data_retention > 0 {
        stream_data_retention_days = stream_settings.data_retention;
    }
    if stream_data_retention_days > cfg.compact.old_data_max_days {
        stream_data_retention_days = cfg.compact.old_data_max_days;
    }
    if stream_data_retention_days == 0 {
        return Ok(()); // no need to check old data
    }

    // get old data by hour, `offset - cfg.compact.old_data_min_hours hours` as old data
    let end_time = offset - hour_micros(cfg.compact.old_data_min_hours);
    let start_time = clamp_sweep_start(
        end_time
            - Duration::try_days(stream_data_retention_days)
                .unwrap()
                .num_microseconds()
                .unwrap(),
        config::utils::time::now_micros(),
        stream_retention_days(&stream_settings),
    );
    if start_time >= end_time {
        return Ok(());
    }
    let hours = infra_file_list::query_old_data_hours(
        org_id,
        stream_type,
        stream_name,
        (start_time, end_time - 1),
        // M31b follow-up: surface lone index-less .vix files for the
        // single-file heal — but never for stream types that are
        // index-less BY DESIGN (their heal probe no-ops; the clause would
        // re-enqueue those hours forever).
        !config::is_vix_index_disabled(stream_type),
    )
    .await?;

    // generate merging job
    add_jobs_for_hours(org_id, stream_type, stream_name, &hours, "old data").await?;

    Ok(())
}

/// Parse `YYYY/MM/DD/HH` hour buckets and enqueue one merge job per hour
/// (idempotent: `add_job` dedups on the unique `(stream, offsets)` row —
/// pending/running hours are left alone, done rows are resurrected).
async fn add_jobs_for_hours(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    hours: &[String],
    lane: &str,
) -> Result<(), anyhow::Error> {
    for hour in hours {
        let column = hour.split('/').collect::<Vec<_>>();
        if column.len() != 4 {
            return Err(anyhow::anyhow!(
                "Unexpected hour format in {hour}, Expected format YYYY/MM/DD/HH",
            ));
        }
        let offset = DateTime::parse_from_rfc3339(&format!(
            "{}-{}-{}T{}:00:00Z",
            column[0], column[1], column[2], column[3]
        ))?
        .with_timezone(&Utc);
        let offset = offset.timestamp_micros();
        log::debug!(
            "[COMPACTOR] generate {lane} job [{org_id}/{stream_type}/{stream_name}] hour: {hour}, offset: {offset}"
        );
        if let Err(e) =
            infra_file_list::add_job_for_sweep(org_id, stream_type, stream_name, offset).await
        {
            return Err(anyhow::anyhow!(
                "[COMPACTOR] add file_list_jobs for {lane} failed: {e}"
            ));
        }
    }
    Ok(())
}

/// M29 merge-debt sweep for one stream: enqueue a merge job for EVERY closed
/// hour in the retention window that still holds >=
/// `ZO_COMPACT_OLD_DATA_MIN_FILES` small (mergeable) files, OLDEST first (the
/// M13 aging discipline). This is what makes the merge pipeline
/// work-conserving: a job visit that consumed only part of its hour (the
/// merge width/byte caps bound one batch), or an hour whose L0 files were
/// built AFTER the hourly scheduled pass visited it (segment-builder lag),
/// is re-enqueued within `ZO_COMPACT_MERGE_DEBT_INTERVAL` seconds instead of
/// waiting for the next hourly old-data pass — and unlike that pass it also
/// covers the newest closed hours inside the `ZO_COMPACT_OLD_DATA_MIN_HOURS`
/// dead zone, which are exactly the hot query window the L0 sliver tax hurts
/// most. Enqueueing is idempotent (`add_job` dedups pending/running hours),
/// so the sweep never floods the job table; converged hours (fewer than
/// min_files small files, or all bytes in near-max_file_size outputs) drop
/// out of the query by themselves.
///
/// Returns the number of hours enqueued (pending/running dedup included —
/// this counts hours the query still flags as holding debt).
pub async fn generate_merge_debt_job_by_stream(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
) -> Result<usize, anyhow::Error> {
    Ok(
        generate_merge_debt_job_by_stream_checked(org_id, stream_type, stream_name)
            .await?
            .unwrap_or(0),
    )
}

/// Like [`generate_merge_debt_job_by_stream`], but returns `Ok(None)` when the
/// stream was skipped because another live compactor still owns its compact
/// offset (so the caller does not mistakenly mark the stream as clean).
pub(super) async fn generate_merge_debt_job_by_stream_checked(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
) -> Result<Option<usize>, anyhow::Error> {
    // ownership was already checked by the caller (consistent hash), but keep
    // the offset-node guard the other generators use so a ring shift never
    // has two nodes sweeping the same stream
    let (offset, node) = db::compact::files::get_offset(org_id, stream_type, stream_name).await;
    if !node.is_empty() && LOCAL_NODE.uuid.ne(&node) && get_node_by_uuid(&node).await.is_some() {
        return Ok(None); // other node owns this stream
    }
    if offset == 0 {
        // no compact offset yet: fall back to the stream's creation stamp,
        // exactly like the current-lane generator
        let schema = infra::schema::get(org_id, stream_name, stream_type).await?;
        if unwrap_stream_created_at(&schema).unwrap_or_default() == 0 {
            return Ok(Some(0)); // no data
        }
    }

    let cfg = get_config();
    let stream_settings = infra::schema::get_settings(org_id, stream_name, stream_type)
        .await
        .unwrap_or_default();
    let mut retention_days = cfg.compact.data_retention_days;
    if stream_settings.data_retention > 0 {
        retention_days = stream_settings.data_retention;
    }
    // same window bound as the old-data lane: never scan further back than
    // old_data_max_days even on effectively-infinite retention
    if retention_days > cfg.compact.old_data_max_days || retention_days <= 0 {
        retention_days = cfg.compact.old_data_max_days;
    }

    // newest CLOSED hour whose files are all settled (is_past_hour's margin:
    // 3 x max_file_retention_time past the hour start) — the debt window's
    // inclusive end is that hour's last microsecond
    let now = config::utils::time::now_micros();
    let mut newest_hour = now - now % hour_micros(1) - hour_micros(1);
    let settle_margin = Duration::try_seconds(cfg.limit.max_file_retention_time as i64)
        .unwrap()
        .num_microseconds()
        .unwrap()
        * 3;
    while newest_hour > 0 && now - newest_hour <= settle_margin {
        newest_hour -= hour_micros(1);
    }
    // The opt-in coverage lane also revisits the open hour. Otherwise a
    // small L0 remainder can wait for hour close despite an elapsed target.
    let end_time = if super::index_coverage::enabled(stream_type) {
        now - now % hour_micros(1) + hour_micros(1) - 1
    } else {
        newest_hour + hour_micros(1) - 1
    };
    let start_time = clamp_sweep_start(
        now - Duration::try_days(retention_days)
            .unwrap()
            .num_microseconds()
            .unwrap(),
        now,
        stream_retention_days(&stream_settings),
    );
    if start_time >= end_time {
        return Ok(Some(0));
    }

    let mut hours = infra_file_list::query_old_data_hours(
        org_id,
        stream_type,
        stream_name,
        (start_time, end_time),
        // M31b follow-up: lone index-less .vix files must keep the hour in
        // debt until the single-file heal indexes them (never for
        // by-design index-less stream types — no-op churn otherwise).
        !config::is_vix_index_disabled(stream_type),
    )
    .await?;
    if hours.is_empty() {
        return Ok(Some(0));
    }
    // oldest cohorts first (M13 aging): "YYYY/MM/DD/HH" sorts chronologically
    hours.sort_unstable();
    let count = hours.len();
    add_jobs_for_hours(org_id, stream_type, stream_name, &hours, "merge debt").await?;
    Ok(Some(count))
}

/// Generate downsampling job by stream and rule
/// 1. get offset from db
/// 2. check if other node is processing
/// 3. create job or return
pub async fn generate_downsampling_job_by_stream_and_rule(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    rule: (i64, i64), // offset, step
) -> Result<(), anyhow::Error> {
    assert!(stream_type == StreamType::Metrics);
    // get last compacted offset
    let (mut offset, node) =
        db::compact::downsampling::get_offset(org_id, stream_type, stream_name, rule).await;
    if !node.is_empty() && LOCAL_NODE.uuid.ne(&node) && get_node_by_uuid(&node).await.is_some() {
        return Ok(()); // other node is processing
    }

    if node.is_empty() || LOCAL_NODE.uuid.ne(&node) {
        let lock_key = format!(
            "/compact/downsampling/{org_id}/{stream_type}/{stream_name}/{}/{}",
            rule.0, rule.1
        );
        let locker = dist_lock::lock(&lock_key, 0).await?;
        // check the working node again, maybe other node locked it first
        let (offset, node) =
            db::compact::downsampling::get_offset(org_id, stream_type, stream_name, rule).await;
        if !node.is_empty() && LOCAL_NODE.uuid.ne(&node) && get_node_by_uuid(&node).await.is_some()
        {
            dist_lock::unlock(&locker).await?;
            return Ok(()); // other node is processing
        }
        // set to current node
        let ret = db::compact::downsampling::set_offset(
            org_id,
            stream_type,
            stream_name,
            rule,
            offset,
            Some(&LOCAL_NODE.uuid.clone()),
        )
        .await;
        dist_lock::unlock(&locker).await?;
        drop(locker);
        ret?;
    }

    // get schema
    let schema = infra::schema::get(org_id, stream_name, stream_type).await?;
    let stream_created = unwrap_stream_created_at(&schema).unwrap_or_default();
    if offset == 0 {
        offset = stream_created
    }
    if offset == 0 {
        return Ok(()); // no data
    }

    let cfg = get_config();
    // check offset
    let time_now: DateTime<Utc> = Utc::now();
    let time_now_day = Utc
        .with_ymd_and_hms(time_now.year(), time_now.month(), time_now.day(), 0, 0, 0)
        .unwrap()
        .timestamp_micros();
    // must wait for at least 3 * max_file_retention_time + 1 day
    // -- first period: the last hour local file upload to storage, write file list
    // -- second period, the last hour file list upload to storage
    // -- third period, we can do the merge, so, at least 3 times of
    // -- 1 day, downsampling is in day level
    // max_file_retention_time
    if offset >= time_now_day
        || time_now.timestamp_micros() - offset
            <= Duration::try_seconds(cfg.limit.max_file_retention_time as i64)
                .unwrap()
                .num_microseconds()
                .unwrap()
                * 3
                + day_micros(1)
        || time_now.timestamp_micros() - rule.0 * 1_000_000 < offset
    {
        return Ok(()); // the time is future, just wait
    }

    log::debug!(
        "[DOWNSAMPLING] generate_downsampling_job_by_stream_and_rule [{org_id}/{stream_type}/{stream_name}] rule: {rule:?}, offset: {offset}"
    );

    // generate downsampling job
    if let Err(e) = infra_file_list::add_job(org_id, stream_type, stream_name, offset).await {
        return Err(anyhow::anyhow!(
            "[DOWNSAMPLING] add file_list_jobs failed: {e}"
        ));
    }

    // write new offset
    let offset = offset + day_micros(1);
    // format to day with zero hour, minutes, seconds
    let offset = offset - offset % day_micros(1);
    db::compact::downsampling::set_offset(
        org_id,
        stream_type,
        stream_name,
        rule,
        offset,
        Some(&LOCAL_NODE.uuid.clone()),
    )
    .await?;

    Ok(())
}

/// compactor run steps on a stream:
/// 3. get a cluster lock for compactor stream
/// 4. read last compacted offset: year/month/day/hour
/// 5. read current hour all files
/// 6. compact small files to big files -> COMPACTOR_MAX_FILE_SIZE
/// 7. write to storage
/// 8. delete small files keys & write big files keys, use transaction
/// 9. delete small files from storage
/// 10. update last compacted offset
/// 11. release cluster lock
pub async fn merge_by_stream(
    worker_tx: mpsc::Sender<(MergeSender, MergeBatch)>,
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    job_id: i64,
    lease_generation: i64,
    offset: i64,
    cancel: &MergeCancellation,
) -> Result<(), anyhow::Error> {
    let cfg = get_config();
    let start = std::time::Instant::now();

    cancel.check("stream schema lookup")?;
    let schema = infra::schema::get(org_id, stream_name, stream_type).await?;
    cancel.check("stream schema lookup")?;
    if schema == Schema::empty() {
        complete_job_without_work(job_id, lease_generation, "deleted_stream", cancel).await?;
        return Ok(());
    }

    log::debug!(
        "[COMPACTOR] merge_by_stream [{org_id}/{stream_type}/{stream_name}] offset: {offset}"
    );

    // Three ages of an hour (2026-09-30):
    // - OPEN (`!is_past_hour(offset)`): the ingester enqueues incremental rounds; only full-size
    //   groups seal, the remainder carries.
    // - CLOSED BUT UNSETTLED: stragglers keep landing for the late-lane window
    //   (`ZO_SEGMENT_LATE_LANE_HOURS`; trace spans are stamped with their start time and reported
    //   at their end). Sealing "whatever ≥ 2 files each 10 s pass finds" here produced a pairwise
    //   cascade — traces 1,294 merges/h, 1,041 of them 2-input, 3.45 TB rewritten per 1.8 TB
    //   ingested. So the same full-group rule holds, with one exception: a below-target remainder
    //   of at least [`MIN_PARTIAL_FAN_IN`] files seals (tiny stragglers coalesce cheaply; two 1.5
    //   GB files wait).
    // - SETTLED: one sweep-up seals whatever is left, exactly once.
    // Healing (the index for index-less files, sidecar-only) does not wait
    // for any of this: see the heal-candidate rules in the partition plan.
    let offset = offset - offset % hour_micros(1);
    let is_open_hour = !super::is_past_hour(offset);
    let is_settled =
        super::is_past_hour(offset + hour_micros(cfg.common.segment_late_lane_hours as i64));

    // A closed hour about to expire under retention is not worth merging
    // (ZO_COMPACT_OLD_DATA_SKIP_EXPIRING_DAYS): the sweeps no longer enqueue
    // such hours, and a job enqueued before the policy (or before the hour
    // aged into the window) completes here without touching its files.
    if !is_open_hour {
        let stream_settings = infra::schema::unwrap_stream_settings(&schema).unwrap_or_default();
        let floor = merge_worth_floor_micros(
            config::utils::time::now_micros(),
            stream_retention_days(&stream_settings),
            cfg.compact.old_data_skip_expiring_days,
        );
        if hour_below_merge_worth_floor(offset, floor) {
            log::info!(
                "[COMPACTOR] merge_by_stream [{org_id}/{stream_type}/{stream_name}] hour {} expires \
                 within ZO_COMPACT_OLD_DATA_SKIP_EXPIRING_DAYS; completing job {job_id} without work",
                offset_time_string(offset),
            );
            complete_job_without_work(job_id, lease_generation, "near_expiry", cancel).await?;
            return Ok(());
        }
    }

    // check offset
    let partition_time_level = get_partition_time_level(stream_type);
    let offset_time: DateTime<Utc> = Utc.timestamp_nanos(offset * 1000);
    let (date_start, date_end) = if partition_time_level == PartitionTimeLevel::Daily {
        (
            offset_time.format("%Y/%m/%d/00").to_string(),
            offset_time.format("%Y/%m/%d/23").to_string(),
        )
    } else {
        (
            offset_time.format("%Y/%m/%d/%H").to_string(),
            offset_time.format("%Y/%m/%d/%H").to_string(),
        )
    };
    // Every round fetches full-size files too: they are excluded from merge
    // grouping below, but the healing probe must see them — index-less L0s
    // above the half-target line are final in size and get their index the
    // moment they land (a corrupt ~max_file_size output is otherwise
    // unreachable by any merge forever, prod 2026-07-29).
    let files = file_list::query_for_merge(
        org_id,
        stream_type,
        stream_name,
        &date_start,
        &date_end,
        true,
    )
    .await
    .map_err(|e| anyhow::anyhow!("query file list failed: {e}"))?;
    cancel.check("file-list query")?;

    log::debug!(
        "[COMPACTOR] merge_by_stream [{org_id}/{stream_type}/{stream_name}] date range: [{date_start},{date_end}], files: {}",
        files.len(),
    );
    if files.is_empty() {
        match infra_file_list::set_job_done_owned(job_id, &LOCAL_NODE.uuid, lease_generation).await
        {
            Ok(true) => log::info!(
                "[COMPACTOR] merge job completed job_id={job_id} generation={lease_generation} outcome=empty_stream"
            ),
            Ok(false) => {
                cancel.cancel();
                return Err(anyhow::anyhow!(
                    "job {job_id} generation {lease_generation} lost ownership on empty-stream completion"
                ));
            }
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "set_job_done_owned failed for job {job_id} generation {lease_generation}: {e}"
                ));
            }
        }
        return Ok(());
    }

    // do partition by partition key
    let mut partition_files_with_size: HashMap<String, Vec<FileKey>> = HashMap::default();
    for file in files {
        let file_name = file.key.clone();
        let prefix = file_name[..file_name.rfind('/').unwrap()].to_string();
        let partition = partition_files_with_size.entry(prefix).or_default();
        partition.push(file.to_owned());
    }

    let stream_settings = infra::schema::unwrap_stream_settings(&schema);
    let bloom_filter_fields = get_stream_setting_bloom_filter_fields(&stream_settings);
    let full_text_search_fields = get_stream_setting_fts_fields(&stream_settings);
    let latest_schema = Arc::new(schema);

    // use multiple threads to merge
    let semaphore = std::sync::Arc::new(Semaphore::new(cfg.limit.file_merge_thread_num));
    let job_cancel = cancel.clone();
    let mut tasks = Vec::with_capacity(partition_files_with_size.len());
    for (prefix, files_with_size) in partition_files_with_size.into_iter() {
        let org_id = org_id.to_string();
        let stream_name = stream_name.to_string();
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        let worker_tx = worker_tx.clone();
        let job_cancel = job_cancel.clone();
        let latest_schema = Arc::clone(&latest_schema);
        let bloom_filter_fields = bloom_filter_fields.clone();
        let full_text_search_fields = full_text_search_fields.clone();
        let task = tokio::task::spawn(async move {
            job_cancel.check("partition planning")?;
            let cfg = get_config();
            let job_strategy = MergeStrategy::from(&cfg.compact.strategy);

            // downsampling applies to metrics only, which are never core files
            #[cfg(feature = "enterprise")]
            let downsampling = stream_type == StreamType::Metrics
                && files_with_size
                    .iter()
                    .filter(|f| !f.key.ends_with(config::FILE_EXT_VIX))
                    .map(|f| f.meta.max_ts)
                    .max()
                    .is_some_and(|max_ts| {
                        get_largest_downsampling_rule(&stream_name, max_ts).is_some()
                    });
            #[cfg(not(feature = "enterprise"))]
            let downsampling = false;

            let PartitionPlan {
                mut batch_groups,
                heal_candidates,
                coverage_candidates,
            } = plan_partition(
                files_with_size,
                &org_id,
                stream_type,
                &stream_name,
                &prefix,
                cfg.compact.merge_size_limits(),
                HourAge {
                    open: is_open_hour,
                    settled: is_settled,
                },
                downsampling,
                &job_strategy,
                super::index_coverage::enabled(stream_type),
            );
            if batch_groups.is_empty()
                && heal_candidates.is_empty()
                && coverage_candidates.is_empty()
            {
                return Ok(MergePartitionOutcome::default());
            }

            let mut repair_probe = |file: FileKey| {
                let latest_schema = Arc::clone(&latest_schema);
                let full_text_search_fields = full_text_search_fields.clone();
                let bloom_filter_fields = bloom_filter_fields.clone();
                let cancel = job_cancel.clone();
                async move {
                    match single_core_file_heal_status(
                        stream_type,
                        &file,
                        latest_schema,
                        full_text_search_fields,
                        bloom_filter_fields,
                        false,
                        &cancel,
                    )
                    .await?
                    {
                        crate::service::vix::core_writer::CoreFileStatus::NeedsRebuild(reason) => {
                            Ok(Some(reason))
                        }
                        crate::service::vix::core_writer::CoreFileStatus::Current
                        | crate::service::vix::core_writer::CoreFileStatus::NeedsFormatUpgrade(_) => {
                            Ok(None)
                        }
                    }
                }
            };
            // Large indexed groups cannot fall back to a full rebuild.
            // Repair incompatible inputs through the same bounded worker
            // queue first, then re-claim the hour with fresh sidecar metadata.
            for batch in &mut batch_groups {
                batch.cancel = job_cancel.clone();
            }
            let (mut batch_groups, replan_required) = queue_required_index_repairs(
                batch_groups,
                cfg.compact.merge_size_limits(),
                &mut repair_probe,
            )
            .await?;
            let candidates = heal_candidates
                .into_iter()
                .map(|file| (file, true))
                .chain(coverage_candidates.into_iter().map(|file| (file, false)));
            let mut heal_candidates = Vec::new();
            for (candidate, legacy) in candidates {
                use super::index_coverage::Coverage;
                job_cancel.check("index coverage planning")?;
                if !super::index_coverage::enabled(stream_type) || candidate.meta.index_size > 0 {
                    heal_candidates.push(candidate);
                    continue;
                }
                match super::index_coverage::probe(&candidate, &job_cancel).await {
                    Ok(Coverage::Missing(file) | Coverage::Unpublished(file)) => {
                        log::info!(
                            "[COMPACTOR] index coverage overdue: {} generation={} target_minutes={}; queueing CAS-protected sidecar heal",
                            file.key,
                            file.meta.index_generation,
                            cfg.common.vix_logs_index_coverage_minutes,
                        );
                        heal_candidates.push(file);
                    }
                    Ok(Coverage::StaleMetadata(file)) => {
                        log::info!(
                            "[COMPACTOR] index coverage metadata stale: {} snapshot_generation={} primary_generation={} primary_index_size={}; refreshing without rebuild",
                            file.key,
                            candidate.meta.index_generation,
                            file.meta.index_generation,
                            file.meta.index_size,
                        );
                        super::index_coverage::refresh(&file, &job_cancel).await?;
                    }
                    Ok(Coverage::NotDue) if legacy => {
                        // Keep the existing early heal of final-size and
                        // closed-hour singleton files. The target only adds
                        // work; it never postpones legacy eligibility.
                        heal_candidates.push(candidate);
                    }
                    Ok(Coverage::NotDue | Coverage::Retired) => {}
                    Err(error) => {
                        job_cancel.check("index coverage probe")?;
                        log::warn!(
                            "[COMPACTOR] index coverage probe failed for {}; preserving visibility: {error:#}",
                            candidate.key,
                        );
                    }
                }
            }
            for candidate in heal_candidates {
                let allow_format_upgrade = cfg.compact.should_upgrade_v4(
                    &org_id,
                    stream_type.as_str(),
                    &stream_name,
                    candidate.meta.max_ts,
                );
                match single_core_file_heal_status(
                    stream_type,
                    &candidate,
                    Arc::clone(&latest_schema),
                    full_text_search_fields.clone(),
                    bloom_filter_fields.clone(),
                    allow_format_upgrade,
                    &job_cancel,
                )
                .await
                {
                    Ok(crate::service::vix::core_writer::CoreFileStatus::NeedsRebuild(reason)) => {
                        log::info!(
                            "[COMPACTOR] {org_id}/{stream_type}/{stream_name}: single-file \
                             healing rebuild of {}: {reason}",
                            candidate.key,
                        );
                        batch_groups.push(MergeBatch {
                            job_id: 0,
                            batch_id: batch_groups.len(),
                            org_id: org_id.clone(),
                            stream_type,
                            stream_name: stream_name.clone(),
                            prefix: prefix.clone(),
                            files: vec![candidate],
                            format_upgrade: false,
                            settled: true,
                            cancel: job_cancel.clone(),
                        });
                    }
                    Ok(crate::service::vix::core_writer::CoreFileStatus::NeedsFormatUpgrade(
                        reason,
                    )) => {
                        log::info!(
                            "[COMPACTOR] {org_id}/{stream_type}/{stream_name}: single-file \
                             v4 format upgrade of {}: {reason}",
                            candidate.key,
                        );
                        batch_groups.push(MergeBatch {
                            job_id: 0,
                            batch_id: batch_groups.len(),
                            org_id: org_id.clone(),
                            stream_type,
                            stream_name: stream_name.clone(),
                            prefix: prefix.clone(),
                            files: vec![candidate],
                            format_upgrade: true,
                            settled: true,
                            cancel: job_cancel.clone(),
                        });
                    }
                    // current file: the no-op path — no batch, no docs IO
                    Ok(crate::service::vix::core_writer::CoreFileStatus::Current) => {}
                    Err(e) => {
                        // Healing is best-effort: failing the job here would
                        // retry a possibly deterministic probe failure
                        // forever and wedge the stream's compaction. The
                        // WARN is the ops signal to re-run the sweep.
                        log::warn!(
                            "[COMPACTOR] {org_id}/{stream_type}/{stream_name}: single-file \
                             healing probe of {} failed (leaving the file as is): {e:#}",
                            candidate.key,
                        );
                    }
                }
            }

            if batch_groups.is_empty() {
                return Ok(MergePartitionOutcome::default()); // no files need to merge
            }

            // send to worker
            let batch_group_len = batch_groups.len();
            let (inner_tx, mut inner_rx) = mpsc::channel(batch_group_len);
            // Commit each batch AS ITS RESULT ARRIVES (streaming, #23): a
            // long job interrupted mid-way (pod roll, lease loss, kill)
            // keeps every batch committed so far, and the re-claim re-plans
            // over the REMAINING files instead of redoing hours of work —
            // the .69 recovery lost hour-14's merges repeatedly to the old
            // collect-all-then-commit shape (2026-08-06). Each commit is
            // individually safe: it is fenced on current job ownership.
            let mut last_error = None;
            let mut lease_lost = false;
            let mut check_guard = HashSet::with_capacity(batch_groups.len());
            let mut orphan_blooms = Vec::new();
            let mut next_batch = 0usize;
            let mut in_flight = 0usize;
            while in_flight > 0 || next_batch < batch_group_len {
                while !lease_lost
                    && !job_cancel.is_cancelled()
                    && in_flight < JOB_BATCH_IN_FLIGHT
                    && next_batch < batch_group_len
                {
                    let mut batch = batch_groups[next_batch].clone();
                    batch.job_id = job_id;
                    if let Err(e) =
                        send_merge_batch(&worker_tx, inner_tx.clone(), batch, &job_cancel).await
                    {
                        log::error!("[COMPACTOR] {e}");
                        return Err(e);
                    }
                    next_batch += 1;
                    in_flight += 1;
                }
                if in_flight == 0 {
                    if next_batch < batch_group_len && last_error.is_none() {
                        last_error = Some(anyhow::anyhow!(
                            "compaction cancelled with {}/{} batches not started",
                            batch_group_len - next_batch,
                            batch_group_len,
                        ));
                    }
                    break;
                }
                let ret = match receive_merge_batch_result(&mut inner_rx, &job_cancel).await {
                    MergeBatchReceive::Result(ret) => ret,
                    MergeBatchReceive::Closed => {
                        last_error = Some(anyhow::anyhow!(
                            "compaction worker result channel closed with {in_flight} batch(es) still in flight"
                        ));
                        break;
                    }
                    MergeBatchReceive::Cancelled => {
                        last_error = Some(anyhow::anyhow!(
                            "compaction cancelled with {in_flight} batch(es) still in flight"
                        ));
                        break;
                    }
                };
                in_flight -= 1;
                let (batch_id, new_files, merged_files) = match ret {
                    Ok(v) => v,
                    Err(e) => {
                        log::error!("[COMPACTOR] merge files failed: {e:#}");
                        last_error = Some(e);
                        continue;
                    }
                };

                if check_guard.contains(&batch_id) {
                    log::warn!(
                        "[COMPACTOR] merge files for stream: [{org_id}/{stream_type}/{stream_name}] found error files, batch_id: {batch_id} duplicate"
                    );
                    continue;
                }
                check_guard.insert(batch_id);

                let Some(batch) = batch_groups.get(batch_id) else {
                    log::error!(
                        "[COMPACTOR] merge result for stream: [{org_id}/{stream_type}/{stream_name}] carries unknown batch_id: {batch_id}"
                    );
                    last_error = Some(anyhow::anyhow!("merge result batch_id {batch_id} unknown"));
                    continue;
                };

                // once the job lease is gone every remaining batch of this
                // job must be discarded too — log each so the uploaded
                // orphans are traceable, then let the re-claimer own them
                if lease_lost {
                    log::warn!(
                        "[COMPACTOR] job {job_id} lease lost: discarding merged output of batch {batch_id} for [{org_id}/{stream_type}/{stream_name}] (orphaned uploads: {:?})",
                        new_files.iter().map(|f| f.key.as_str()).collect::<Vec<_>>(),
                    );
                    continue;
                }

                // Delete EXACTLY the inputs whose rows made it into the
                // merged output. The batch may be a superset: size-mismatch
                // downloads are skipped, the size budget can cut a batch
                // short, and a group can shrink below two survivors —
                // deleting the whole batch in those cases threw away live
                // rows (2026-07-30 audit). Skipped files stay in the
                // file_list untouched and merge on a later cycle.
                if merged_files.len() < batch.files.len() {
                    let merged_keys: HashSet<&str> =
                        merged_files.iter().map(|f| f.key.as_str()).collect();
                    let skipped = batch
                        .files
                        .iter()
                        .map(|f| f.key.as_str())
                        .filter(|k| !merged_keys.contains(k))
                        .collect::<Vec<_>>();
                    // counts at info; the full path list only at debug — at
                    // width 128 this printed hundreds of paths per batch and
                    // the spam re-ingests into obs itself
                    log::info!(
                        "[COMPACTOR] merge batch {batch_id} for [{org_id}/{stream_type}/{stream_name}] merged {}/{} files; keeping {} unmerged for a later cycle",
                        merged_files.len(),
                        batch.files.len(),
                        skipped.len(),
                    );
                    log::debug!(
                        "[COMPACTOR] merge batch {batch_id} for [{org_id}/{stream_type}/{stream_name}] unmerged files: {skipped:?}"
                    );
                }

                // delete small files keys & write big files keys, use transaction
                let events = build_commit_events(new_files, &merged_files);
                if events.is_empty() {
                    // nothing merged and nothing to delete (e.g. too few
                    // healthy survivors): release the batch with NO
                    // file_list writes at all
                    log::info!(
                        "[COMPACTOR] merge batch {batch_id} for [{org_id}/{stream_type}/{stream_name}] produced no output and consumed no inputs; releasing it with no file_list changes"
                    );
                    continue;
                }

                // write file list to storage. A failed commit FAILS the job
                // (recorded in last_error): the merged output was uploaded
                // but the inputs stay live in file_list, so the job must
                // return to pending and re-merge — silently continuing used
                // to mark the job done and re-merge the same inputs every
                // cycle forever.
                //
                // The commit is FENCED on current job ownership (a single
                // conditional UPDATE on file_list_jobs): if the lease was
                // lost — re-pended after a heartbeat gap and possibly
                // re-claimed by another node — writing would double-commit
                // the same inputs with the new owner (permanent duplicate
                // rows), so the whole result is discarded instead and only
                // the uploaded objects are orphaned.
                match commit_batch_if_owner(
                    job_id,
                    &LOCAL_NODE.uuid,
                    lease_generation,
                    &org_id,
                    stream_type,
                    &events,
                )
                .await
                {
                    Ok(FencedCommit::Committed) => {}
                    Ok(FencedCommit::LeaseLost) => {
                        log::error!(
                            "[COMPACTOR] job {job_id} for [{org_id}/{stream_type}/{stream_name}] lost its lease before commit: DISCARDING batch {batch_id} and every remaining batch of this job; the current lease holder re-merges the hour (orphaned uploads: {:?})",
                            events
                                .iter()
                                .filter(|f| !f.deleted)
                                .map(|f| f.key.as_str())
                                .collect::<Vec<_>>(),
                        );
                        last_error = Some(anyhow::anyhow!("job {job_id} lease lost before commit"));
                        lease_lost = true;
                        job_cancel.cancel();
                        continue;
                    }
                    // fence query or file_list write failed: nothing proven
                    // lost, so later batches still fence for themselves —
                    // but the job must fail and re-run
                    Err(e) => {
                        log::error!(
                            "[COMPACTOR] job {job_id} for [{org_id}/{stream_type}/{stream_name}] commit of batch {batch_id} failed: {e}"
                        );
                        last_error = Some(e);
                        continue;
                    }
                }

                // Post-commit, the retired inputs are dead objects: their
                // file_list rows are gone, so nothing can reach them again
                // except this node's disk cache. Drop them now (data key +
                // the `.vxi` sidecar key) on PURE compactors — a node that
                // also serves queries may still be reading them through the
                // broadcast cache; eviction there stays with the receiver.
                // This runs after the commit and the merge's own reads of
                // these objects are finished; upcoming batches read different
                // files, so a concurrent merge is never affected.
                if LOCAL_NODE.is_compactor() && !LOCAL_NODE.is_querier() {
                    let mut evict = Vec::with_capacity(merged_files.len() * 2);
                    for file in merged_files.iter() {
                        evict.push(file.key.clone());
                        if let Some(sidecar) =
                            config::vix_sidecar_key(&file.key, file.meta.index_generation)
                        {
                            evict.push(sidecar);
                        }
                    }
                    file_data::delete::add(evict);
                }

                // collect orphan blooms after writing file list successfully
                // — only the files actually deleted release their blooms;
                // the date travels with the version (different hours keep
                // different `.bf` objects)
                for file in merged_files.iter() {
                    if file.meta.bloom_ver > 0
                        && let Ok((_, date_key, _)) =
                            config::utils::parquet::parse_file_key_columns(&file.key)
                    {
                        orphan_blooms.push((date_key, file.meta.bloom_ver));
                    }
                }
            }
            drop(permit);
            if let Some(e) = last_error {
                return Err(e);
            }
            Ok(MergePartitionOutcome {
                orphan_blooms,
                replan_required,
            })
        });
        tasks.push(task);
    }

    // Collect EVERY partition task before acting on any error: the old
    // `task.await??` loop returned on the first failure while sibling tasks
    // kept running detached — their commits could then race the re-claimer
    // of the re-pended job. join_all guarantees no task is still running
    // when this function returns (and the per-batch commit fence above
    // covers the re-claim race itself).
    let task_results = futures::future::join_all(tasks).await;
    let mut orphan_blooms = Vec::new();
    let mut replan_required = false;
    let mut first_error: Option<anyhow::Error> = None;
    for task_result in task_results {
        match task_result {
            Ok(Ok(outcome)) => {
                orphan_blooms.extend(outcome.orphan_blooms);
                replan_required |= outcome.replan_required;
            }
            Ok(Err(e)) => {
                log::error!(
                    "[COMPACTOR] merge_by_stream [{org_id}/{stream_type}/{stream_name}] partition task failed: {e:#}"
                );
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
            Err(e) => {
                log::error!(
                    "[COMPACTOR] merge_by_stream [{org_id}/{stream_type}/{stream_name}] partition task panicked or was cancelled: {e}"
                );
                if first_error.is_none() {
                    first_error = Some(e.into());
                }
            }
        }
    }
    if let Some(e) = first_error {
        return Err(e);
    }

    // Merge-driven orphan `.bf` cleanup: the retired inputs' `bloom_ver`s may
    // now be unreferenced — without this, their `.bf` objects wait for a
    // builder pass over a pending bucket that never re-pends (index-off
    // outputs, hours emptied by retention). Best-effort: GC errors are
    // logged inside and never fail the merge.
    super::bloom::cleanup_orphan_blooms(org_id, stream_type, stream_name, &orphan_blooms).await;

    complete_merge_pass(
        job_id,
        &LOCAL_NODE.uuid,
        lease_generation,
        replan_required,
        cancel,
    )
    .await?;
    log::info!(
        "[COMPACTOR] merge job completed job_id={job_id} generation={lease_generation} outcome={} elapsed_ms={}",
        if replan_required {
            "index_repair_replan"
        } else {
            "done"
        },
        start.elapsed().as_millis(),
    );

    // metrics
    let time = start.elapsed().as_secs_f64();
    metrics::COMPACT_USED_TIME
        .with_label_values(&[org_id, stream_type.as_str()])
        .inc_by(time);

    Ok(())
}

/// Complete a claimed merge job that has nothing to do (deleted stream,
/// near-expiry hour) under the lease fence. Lost ownership cancels the job
/// and errors, exactly like a lost lease mid-merge.
async fn complete_job_without_work(
    job_id: i64,
    lease_generation: i64,
    outcome: &'static str,
    cancel: &MergeCancellation,
) -> Result<(), anyhow::Error> {
    match infra_file_list::set_job_done_owned(job_id, &LOCAL_NODE.uuid, lease_generation).await {
        Ok(true) => {
            log::info!(
                "[COMPACTOR] merge job completed job_id={job_id} generation={lease_generation} outcome={outcome}"
            );
            Ok(())
        }
        Ok(false) => {
            cancel.cancel();
            Err(anyhow::anyhow!(
                "job {job_id} generation {lease_generation} lost ownership on {outcome} completion"
            ))
        }
        Err(e) => Err(anyhow::anyhow!(
            "set_job_done_owned failed for job {job_id} generation {lease_generation}: {e}"
        )),
    }
}

/// `YYYY/MM/DD/HH` of an hour-aligned microsecond offset (log rendering).
fn offset_time_string(offset: i64) -> String {
    Utc.timestamp_nanos(offset * 1000)
        .format("%Y/%m/%d/%H")
        .to_string()
}

/// A sidecar repair publishes in place and returns no file-list events.
/// Its dependent merge is still unfinished, even if another publisher won
/// the sidecar CAS. Requeue under the lease fence and read fresh generations
/// on the next claim; never execute the pre-repair batch snapshot.
async fn complete_merge_pass(
    job_id: i64,
    node: &str,
    lease_generation: i64,
    replan_required: bool,
    cancel: &MergeCancellation,
) -> Result<(), anyhow::Error> {
    cancel.check("job completion")?;
    let (operation, result) = if replan_required {
        (
            "set_job_pending_owned",
            infra_file_list::set_job_pending_owned(job_id, node, lease_generation).await,
        )
    } else {
        (
            "set_job_done_owned",
            infra_file_list::set_job_done_owned(job_id, node, lease_generation).await,
        )
    };
    match result {
        Ok(true) => Ok(()),
        Ok(false) => {
            cancel.cancel();
            Err(anyhow::anyhow!(
                "job {job_id} generation {lease_generation} lost ownership before {operation}"
            ))
        }
        Err(e) => Err(anyhow::anyhow!(
            "{operation} failed for job {job_id} generation {lease_generation}: {e}"
        )),
    }
}

/// Preflight only groups that cannot safely use the full-rebuild fallback.
/// Keep compatible groups runnable and replace each incompatible group with
/// its singleton repairs. Probe failures are required-work errors, unlike
/// the best-effort healing sweep of files outside merge groups.
async fn queue_required_index_repairs<F, Fut>(
    batches: Vec<MergeBatch>,
    limits: MergeSizeLimits,
    mut heal_reason: F,
) -> Result<(Vec<MergeBatch>, bool), anyhow::Error>
where
    F: FnMut(FileKey) -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, anyhow::Error>>,
{
    let mut planned = Vec::with_capacity(batches.len());
    let mut replan_required = false;
    for mut batch in batches {
        let (original_size, compressed_size) =
            batch
                .files
                .iter()
                .fold((0_i64, 0_i64), |(original, compressed), file| {
                    (
                        original.saturating_add(file.meta.original_size),
                        compressed.saturating_add(file.meta.compressed_size),
                    )
                });
        let requires_indexed_merge = batch.files.len() > 1
            && batch
                .files
                .iter()
                .all(|file| file.key.ends_with(config::FILE_EXT_VIX))
            && indexed_group_exceeds_global_rebuild_limit(
                batch.stream_type,
                batch.files.iter().all(|file| file.meta.index_size > 0),
                original_size,
                compressed_size,
                limits,
            );
        let mut repairs = Vec::new();
        if requires_indexed_merge {
            for file in &batch.files {
                batch.cancel.check("required index repair probe")?;
                let reason = match heal_reason(file.clone()).await {
                    Ok(reason) => reason,
                    Err(error) => {
                        // Preflight runs before the worker's missing-input
                        // recovery. Preserve that recovery here, with HEAD
                        // confirming a missing DATA object before deletion.
                        if storage::is_not_found_error(&error) {
                            batch.cancel.check("missing repair input reconciliation")?;
                            reconcile_missing_merge_inputs(std::slice::from_ref(file)).await;
                        }
                        return Err(error.context(format!(
                            "required index repair probe of {} failed",
                            file.key
                        )));
                    }
                };
                if let Some(reason) = reason {
                    log::info!(
                        "[COMPACTOR] {}/{}/{}: queueing index repair of {} before large indexed merge: {reason}",
                        batch.org_id,
                        batch.stream_type,
                        batch.stream_name,
                        file.key,
                    );
                    repairs.push(file.clone());
                }
            }
        }
        if repairs.is_empty() {
            batch.batch_id = planned.len();
            planned.push(batch);
        } else {
            replan_required = true;
            batch.files.clear();
            for file in repairs {
                planned.push(MergeBatch {
                    batch_id: planned.len(),
                    files: vec![file],
                    ..batch.clone()
                });
            }
        }
    }
    Ok((planned, replan_required))
}

/// Where an hour stands in its life: open (the ingester still enqueues
/// incremental rounds), closed but unsettled (stragglers land for
/// `ZO_SEGMENT_LATE_LANE_HOURS`), or settled (the one sweep-up round).
#[derive(Clone, Copy, Debug)]
struct HourAge {
    open: bool,
    settled: bool,
}

/// One partition's plan for a round: the merge batches and the files whose
/// index state gets a healing probe.
#[derive(Default)]
struct PartitionPlan {
    batch_groups: Vec<MergeBatch>,
    heal_candidates: Vec<FileKey>,
    coverage_candidates: Vec<FileKey>,
}

/// Classify one partition's files (pure - no IO) into merge batches and
/// healing-probe candidates.
///
/// - Core files (`.vix`) and flat data files (parquet/vortex) never merge together, and core groups
///   are sidecar-homogeneous: indexed and index-less core files never share a group (a mixed group
///   rejects the dictionary fast path and rebuilds every input).
/// - A file above either active half-target is final, matching the debt query. Original bytes
///   always bound decoding; compressed bytes optionally bound storage.
/// - Healing probes (container-metadata cheap; a current file is a no-op): index-less final files
///   every round - the index is the only thing they still need and it is built sidecar-only,
///   without rewriting the data (waiting for the closed-hour pass here was the "2 h lag": logs L0s
///   landed at 2.7 GB and stayed unindexed until 75-130 min after close); on settled rounds also
///   every indexed final file (a defective one - e.g. an unreadable dictionary - is otherwise
///   unreachable by any merge forever) and every sub-half core file batching left out; and, once
///   the hour is closed, a partition's lone core file (it can never form a >= 2 group, so outdated
///   index capabilities would keep it forever).
/// - `downsampling` (enterprise metrics rule): every sub-half flat file forms one batch regardless
///   of size.
#[allow(clippy::too_many_arguments)]
fn plan_partition(
    files_with_size: Vec<FileKey>,
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    prefix: &str,
    limits: MergeSizeLimits,
    age: HourAge,
    downsampling: bool,
    job_strategy: &MergeStrategy,
    coverage_enabled: bool,
) -> PartitionPlan {
    // Downsampling aggregates across the full legacy batch (for example AVG).
    // Splitting it by a new byte target would change aggregation semantics.
    let limits = if downsampling {
        MergeSizeLimits::new(limits.original, 0)
    } else {
        limits
    };
    let (core_files, flat_candidates): (Vec<FileKey>, Vec<FileKey>) = files_with_size
        .into_iter()
        .partition(|f| f.key.ends_with(config::FILE_EXT_VIX));
    let (plain_candidates, indexed_candidates): (Vec<FileKey>, Vec<FileKey>) =
        core_files.into_iter().partition(|f| f.meta.index_size == 0);
    let (_final_flat, mut flat_files): (Vec<FileKey>, Vec<FileKey>) = flat_candidates
        .into_iter()
        .partition(|f| limits.is_final(f.meta.original_size, f.meta.compressed_size));
    let (final_plain, mut plain_core): (Vec<FileKey>, Vec<FileKey>) = plain_candidates
        .into_iter()
        .partition(|f| limits.is_final(f.meta.original_size, f.meta.compressed_size));
    let (final_indexed, mut indexed_core): (Vec<FileKey>, Vec<FileKey>) = indexed_candidates
        .into_iter()
        .partition(|f| limits.is_final(f.meta.original_size, f.meta.compressed_size));
    let final_core_files: Vec<FileKey> = final_plain.into_iter().chain(final_indexed).collect();

    for files in [&mut flat_files, &mut plain_core, &mut indexed_core] {
        match job_strategy {
            MergeStrategy::FileSize => {
                files.sort_by_key(|k| {
                    limits.sort_size(k.meta.original_size, k.meta.compressed_size)
                });
            }
            MergeStrategy::FileTime => {
                files.sort_by_key(|k| k.meta.min_ts);
            }
            MergeStrategy::TimeRange => {
                *files = sort_by_time_range(std::mem::take(files));
            }
        }
    }
    let core_total = plain_core.len() + indexed_core.len();
    let single_core_heal_candidate = core_total == 1 && !age.open;

    let mut plan = PartitionPlan::default();
    if downsampling && !flat_files.is_empty() {
        plan.batch_groups.push(MergeBatch {
            job_id: 0,
            batch_id: 0,
            org_id: org_id.to_string(),
            stream_type,
            stream_name: stream_name.to_string(),
            prefix: prefix.to_string(),
            files: std::mem::take(&mut flat_files),
            format_upgrade: false,
            settled: age.settled,
            cancel: MergeCancellation::default(),
        });
    }
    for files in [&flat_files, &plain_core, &indexed_core] {
        group_files_into_batches(
            &mut plan.batch_groups,
            files,
            org_id,
            stream_type,
            stream_name,
            prefix,
            limits,
            age.settled,
            job_strategy,
        );
    }

    // Preserve all legacy merge/heal decisions. Only previously deferred,
    // index-less remainders enter the bounded object-age probe.
    if coverage_enabled && !single_core_heal_candidate && !age.settled {
        let batched: HashSet<&str> = plan
            .batch_groups
            .iter()
            .flat_map(|batch| batch.files.iter().map(|file| file.key.as_str()))
            .collect();
        plan.coverage_candidates.extend(
            plain_core
                .iter()
                .filter(|file| !batched.contains(file.key.as_str()))
                .cloned(),
        );
    }

    if single_core_heal_candidate {
        plan.heal_candidates
            .extend(plain_core.into_iter().chain(indexed_core));
    } else if age.settled {
        let batched: std::collections::HashSet<&str> = plan
            .batch_groups
            .iter()
            .flat_map(|b| b.files.iter().map(|f| f.key.as_str()))
            .collect();
        let left_out: Vec<FileKey> = plain_core
            .iter()
            .chain(indexed_core.iter())
            .filter(|f| !batched.contains(f.key.as_str()))
            .cloned()
            .collect();
        plan.heal_candidates.extend(left_out);
    }
    plan.heal_candidates.extend(
        final_core_files
            .into_iter()
            .filter(|f| age.settled || f.meta.index_size == 0),
    );
    plan
}

/// A below-target remainder in an UNSETTLED hour seals only when it holds at
/// least this many files: tiny stragglers (7-row late slices, 600+/h on
/// traces) coalesce cheaply while two 1.5 GB files wait for the sweep-up
/// instead of starting a pairwise cascade. Amplification on the tiny files is
/// bounded by log₈ of their count and their bytes are negligible.
const MIN_PARTIAL_FAN_IN: usize = 8;

/// Upper original-byte bound for widening tiny index-off `.vix` batches past
/// `max_file_count` so widened batches stay fast and in the small-rebuild lane.
const TINY_BATCH_MAX_ORIGINAL_BYTES: i64 = 256 * 1024 * 1024;

/// Compute the effective file-count cap for the current batch + next candidate.
/// Shared by `group_files_into_batches` and `merge_files` so every planned
/// batch remains 100% consumable in a single pass (M29 invariant).
#[inline]
fn effective_batch_file_cap(
    cfg: &config::config::Config,
    base_cap: usize,
    batch_files: &[FileKey],
    batch_original_bytes: i64,
    candidate: &FileKey,
) -> usize {
    let tiny_cap = cfg.compact.tiny_max_file_count as usize;
    let tiny_max_bytes = (cfg.compact.tiny_file_max_mb as i64).saturating_mul(1024 * 1024);
    if base_cap == 0 || tiny_max_bytes <= 0 || tiny_cap <= base_cap {
        return base_cap;
    }
    let next_original = batch_original_bytes.saturating_add(candidate.meta.original_size);
    if next_original > TINY_BATCH_MAX_ORIGINAL_BYTES {
        return base_cap;
    }
    let is_tiny_index_off_vix = |f: &FileKey| {
        f.key.ends_with(config::FILE_EXT_VIX)
            && f.meta.index_size == 0
            && f.meta.original_size <= tiny_max_bytes
    };
    if is_tiny_index_off_vix(candidate) && batch_files.iter().all(is_tiny_index_off_vix) {
        let cap = if cfg.compact.max_group_files > 0 {
            tiny_cap.min(cfg.compact.max_group_files)
        } else {
            tiny_cap
        };
        cap.max(base_cap)
    } else {
        base_cap
    }
}

/// M31b shape-D decision: keep an unsettled non-final merge of index-off `.vix`
/// files index-off so intermediate hops do cheap docs-only compaction and build
/// the inverted index once when the file crosses half-target or settles.
#[allow(clippy::too_many_arguments)]
#[inline]
fn should_defer_index_on_core_merge(
    settled: bool,
    force_rebuild: bool,
    input_count: usize,
    all_inputs_index_off: bool,
    original_size: i64,
    compressed_size: i64,
    limits: MergeSizeLimits,
    defer_max_bytes: i64,
) -> bool {
    defer_max_bytes > 0
        && !settled
        && !force_rebuild
        && input_count >= 2
        && all_inputs_index_off
        && original_size <= defer_max_bytes
        && !limits.is_final(original_size, compressed_size)
}

/// Cut `files` (already sorted by the job strategy) into merge batches
/// bounded by the active byte budgets and
/// `compact.max_group_files`, appending them to `batch_groups`. A full group
/// always seals. The below-budget trailing remainder seals when the hour is
/// `settled` (the straggler window has passed — see `merge_by_stream`) or
/// when it already holds [`MIN_PARTIAL_FAN_IN`] files; otherwise it carries
/// to the next round. Lists of one file produce no batch.
#[allow(clippy::too_many_arguments)]
fn group_files_into_batches(
    batch_groups: &mut Vec<MergeBatch>,
    files: &[FileKey],
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    prefix: &str,
    limits: MergeSizeLimits,
    settled: bool,
    job_strategy: &MergeStrategy,
) {
    let cfg = get_config();
    // M29: cut groups at max_file_count too — merge_files consumes at most
    // that many files per batch (#51 width cap), so a wider group's tail was
    // dispatched, dropped on the floor, and re-planned + re-queried on the
    // NEXT visit of the hour (prod 2026-08-24: 208 "keeping N unmerged"
    // partial batches per 30m). Cutting here makes every dispatched batch
    // fully consumable in one pass; output sizes are unchanged (the consumer
    // sealed exactly this many files per output before as well).
    let max_group_len = match (cfg.compact.max_group_files, cfg.compact.max_file_count) {
        (0, 0) => 0,
        (g, 0) => g,
        (0, c) => c as usize,
        (g, c) => std::cmp::min(g, c as usize),
    };
    let mut new_file_list: Vec<FileKey> = Vec::new();
    let mut new_file_size: i64 = 0;
    let mut new_compressed_size: i64 = 0;
    for file in files.iter() {
        let effective_max_len =
            effective_batch_file_cap(&cfg, max_group_len, &new_file_list, new_file_size, file);
        if limits.exceeds_plan(
            new_file_size.saturating_add(file.meta.original_size),
            new_compressed_size.saturating_add(file.meta.compressed_size),
        ) || (effective_max_len > 0 && new_file_list.len() >= effective_max_len)
        {
            if new_file_list.len() <= 1 {
                if *job_strategy == MergeStrategy::FileSize {
                    break;
                }
                // Closed-hour debt discovery counts <= half-target files as
                // constructively mergeable. Under FileTime, a near-target
                // file between two such small files used to replace the
                // first singleton, so the hour was rediscovered forever but
                // never produced a batch. Retain the smaller singleton
                // across an interleaver; once a second small file arrives it
                // forms a real batch. Unsettled hours keep their original
                // adjacency behavior to avoid premature sealing.
                if settled
                    && *job_strategy == MergeStrategy::FileTime
                    && new_file_list.first().is_some_and(|current| {
                        limits.sort_size(current.meta.original_size, current.meta.compressed_size)
                            <= limits.sort_size(file.meta.original_size, file.meta.compressed_size)
                    })
                {
                    continue;
                }
                new_file_list.clear();
                new_file_size = file.meta.original_size;
                new_compressed_size = file.meta.compressed_size;
                new_file_list.push(file.clone());
                continue; // replace previous file with current file
            }
            batch_groups.push(MergeBatch {
                job_id: 0,
                batch_id: batch_groups.len(),
                org_id: org_id.to_string(),
                stream_type,
                stream_name: stream_name.to_string(),
                prefix: prefix.to_string(),
                files: new_file_list.clone(),
                format_upgrade: false,
                settled,
                cancel: MergeCancellation::default(),
            });
            new_file_size = 0;
            new_compressed_size = 0;
            new_file_list.clear();
        }
        new_file_size = new_file_size.saturating_add(file.meta.original_size);
        new_compressed_size = new_compressed_size.saturating_add(file.meta.compressed_size);
        new_file_list.push(file.clone());
        if new_file_list.len() > 1 && limits.reached(new_file_size, new_compressed_size) {
            batch_groups.push(MergeBatch {
                job_id: 0,
                batch_id: batch_groups.len(),
                org_id: org_id.to_string(),
                stream_type,
                stream_name: stream_name.to_string(),
                prefix: prefix.to_string(),
                files: std::mem::take(&mut new_file_list),
                format_upgrade: false,
                settled,
                cancel: MergeCancellation::default(),
            });
            new_file_size = 0;
            new_compressed_size = 0;
        }
    }
    // An enabled target seals on equality too. Legacy mode keeps its original
    // look-ahead cut. Until the hour is settled
    // more files will arrive, and sealing a small remainder now would force
    // re-merging it later (write amplification): carry it, unless it is already
    // MIN_PARTIAL_FAN_IN files wide. The settled sweep-up seals whatever is left.
    if new_file_list.len() > 1 && (settled || new_file_list.len() >= MIN_PARTIAL_FAN_IN) {
        batch_groups.push(MergeBatch {
            job_id: 0,
            batch_id: batch_groups.len(),
            org_id: org_id.to_string(),
            stream_type,
            stream_name: stream_name.to_string(),
            prefix: prefix.to_string(),
            files: new_file_list.clone(),
            format_upgrade: false,
            settled,
            cancel: MergeCancellation::default(),
        });
    }
}

/// M20b: which compactor parquet merges plan their `ORDER BY` at a single
/// partition (see `DataFusionContextBuilder::single_partition`) — extends
/// M13's segment-builder treatment to the compactor invocation.
///
/// Blast radius deliberately limited to METADATA-class streams: their merge
/// groups are size-capped, so the bounded inputs gain nothing from parallel
/// sort, and the repartitioned min-floor plan was prod's compactor killer
/// (116MB→6GB DataFusion spikes in ~2s merging the former worst case
/// default/metadata/trace_list_index — that writer was removed 2026-10-15,
/// upstream #13809; nothing read the stream back; 98 spikes >2GB per 30min,
/// ~24 compactor OOM kills in 40min on .111): one ExternalSorter spills
/// correctly where RepartitionExec buffers unspillably. The remaining
/// Metadata-class stream is distinct_values_*, which the same bounded
/// group sizes still apply to. Data streams (logs/traces/metrics/index)
/// keep the multi-partition plan they have always used until a matching
/// failure class justifies widening.
fn compact_single_partition_sort(stream_type: StreamType) -> bool {
    stream_type == StreamType::Metadata
}

/// The stream-level inputs a merge derives its output from: the current
/// registry schema (column target types), the index field plan and the
/// storage class. Loaded once per batch, before any input byte is read.
struct MergeStreamSettings {
    latest_schema: Arc<Schema>,
    full_text_search_fields: Vec<String>,
    bloom_filter_fields: Vec<String>,
    storage_type: StorageType,
}

impl MergeStreamSettings {
    async fn load(
        org_id: &str,
        stream_name: &str,
        stream_type: StreamType,
    ) -> Result<Self, anyhow::Error> {
        let latest_schema = infra::schema::get(org_id, stream_name, stream_type).await?;
        let stream_settings = infra::schema::unwrap_stream_settings(&latest_schema);
        Ok(Self {
            bloom_filter_fields: get_stream_setting_bloom_filter_fields(&stream_settings),
            full_text_search_fields: get_stream_setting_fts_fields(&stream_settings),
            storage_type: stream_settings
                .map(|s| s.storage_type)
                .unwrap_or(StorageType::Normal),
            latest_schema: Arc::new(latest_schema),
        })
    }
}

/// Fold the inputs' file_list metadata into the merged output's provisional
/// meta (the merge's own stats replace records/range after it runs).
fn fold_merge_group_meta(files: &[FileKey]) -> Result<FileMeta, anyhow::Error> {
    let (min_ts, max_ts, records, original_size) = files.iter().fold(
        (i64::MAX, i64::MIN, 0, 0),
        |(min_ts, max_ts, records, size), file| {
            (
                min_ts.min(file.meta.min_ts),
                max_ts.max(file.meta.max_ts),
                records + file.meta.records,
                size + file.meta.original_size,
            )
        },
    );
    if records == 0 {
        return Err(anyhow::anyhow!("merge_files error: records is 0"));
    }
    Ok(FileMeta {
        min_ts: if min_ts == i64::MAX { 0 } else { min_ts },
        max_ts: if max_ts == i64::MIN { 0 } else { max_ts },
        records,
        original_size,
        compressed_size: 0,
        flattened: false,
        index_size: 0,
        bloom_ver: 0,
        ..Default::default()
    })
}

/// Cache the merge inputs (and eligible VIX sidecars) whole in the disk
/// cache under a bounded byte/request budget. Returns the keys of DATA
/// objects found missing in the object store — their file_list rows are
/// already removed. Kept as its own phase in production telemetry so
/// object-store latency cannot masquerade as encoder cost.
async fn prefetch_merge_inputs(
    thread_id: usize,
    files: &[FileKey],
    is_core_group: bool,
    start: std::time::Instant,
    cancel: &MergeCancellation,
) -> Result<Vec<String>, anyhow::Error> {
    let prefetch_started = std::time::Instant::now();
    let deleted_files = cache_remote_files(files).await?;
    cancel.check("merge input prefetch")?;
    metrics::COMPACT_VIX_PHASE_DURATION
        .with_label_values(&["prefetch", if is_core_group { "core" } else { "flat" }])
        .observe(prefetch_started.elapsed().as_secs_f64());
    log::info!(
        "[COMPACTOR:WORKER:{thread_id}] prefetched {} merge input data object(s) and eligible VIX sidecar(s), took: {} ms",
        files.len(),
        start.elapsed().as_millis()
    );
    Ok(deleted_files)
}

// merge small files into big file, upload to storage, returns the big file key and merged files
// params:
// - thread_id: the id of the thread
// - org_id: the id of the organization
// - stream_type: the type of the stream
// - stream_name: the name of the stream
// - prefix: the prefix of the files
// - files_with_size: the files to merge
// returns:
// - new_files: the merged output files
// - retain_file_list: EXACTLY the input files whose rows made it into new_files — the only files
//   the caller may delete. Inputs left out (size-budget cut, size-mismatch skip, dropped-invalid,
//   lone survivor) are NOT in it: they stay live in the file_list and retry later.
#[allow(clippy::too_many_arguments)]
pub async fn merge_files(
    thread_id: usize,
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    prefix: &str,
    files_with_size: &[FileKey],
    format_upgrade: bool,
    settled: bool,
    cancel: &MergeCancellation,
    diagnostics: Option<crate::service::vix::core_writer::MergeStartContext>,
) -> Result<(Vec<FileKey>, Vec<FileKey>), anyhow::Error> {
    let start = std::time::Instant::now();
    cancel.check("merge input planning")?;

    // batch selection groups same-kind files only (see merge_by_stream); a
    // mixed group would corrupt whichever writer ran, so reject it loudly
    let is_core_group = files_with_size
        .first()
        .is_some_and(|f| f.key.ends_with(config::FILE_EXT_VIX));
    if files_with_size
        .iter()
        .any(|f| f.key.ends_with(config::FILE_EXT_VIX) != is_core_group)
    {
        return Err(anyhow::anyhow!(
            "merge_files got a mixed core/flat file group: {:?}",
            files_with_size.iter().map(|f| &f.key).collect::<Vec<_>>()
        ));
    }

    #[cfg(feature = "enterprise")]
    let is_match_downsampling_rule = get_largest_downsampling_rule(
        stream_name,
        files_with_size.iter().map(|f| f.meta.max_ts).max().unwrap(),
    )
    .is_some();

    #[cfg(not(feature = "enterprise"))]
    let is_match_downsampling_rule = false;

    // A single-file CORE batch is a deliberate healing rebuild
    // (merge_by_stream's capability probe enqueues it): let it through the
    // >= 2 guards and the size budget — the rebuilt output replaces the
    // input at roughly its own size, so the group-size cap does not apply.
    // A single-file format-upgrade batch (`format_upgrade == true`) also
    // replaces one input in place, but routes through `execute_core_merge` ->
    // `merge_core_files_v4` (`force_rebuild = false`) instead of sidecar-only
    // healing or full `_source` term rebuilds.
    let is_single_core_heal = is_core_group && files_with_size.len() == 1 && !format_upgrade;
    let is_single_core_upgrade = is_core_group && files_with_size.len() == 1 && format_upgrade;
    let is_single_core_op = is_single_core_heal || is_single_core_upgrade;

    if files_with_size.len() <= 1 && !is_match_downsampling_rule && !is_single_core_op {
        return Ok((Vec::new(), Vec::new()));
    }

    let mut new_file_size: i64 = 0;
    let mut new_compressed_file_size: i64 = 0;
    let mut new_file_list = Vec::new();
    let cfg = get_config();
    let limits = cfg.compact.merge_size_limits();
    let base_width_cap = usize::try_from(cfg.compact.max_file_count).unwrap_or(0);
    for file in files_with_size.iter() {
        let effective_width_cap =
            effective_batch_file_cap(&cfg, base_width_cap, &new_file_list, new_file_size, file);
        if (limits.exceeds_execution(
            new_file_size.saturating_add(file.meta.original_size),
            new_compressed_file_size.saturating_add(file.meta.compressed_size),
        )
            // #51: bound the merge WIDTH too — bytes alone let sliver-debt
            // hours stack 1,600+ files into one k-way merge (memory tracks
            // width; heap CPU superlinear). The remainder merges next pass.
            || (effective_width_cap > 0 && new_file_list.len() >= effective_width_cap))
            && !is_match_downsampling_rule
            && !is_single_core_op
        {
            break;
        }
        new_file_size = new_file_size.saturating_add(file.meta.original_size);
        new_compressed_file_size =
            new_compressed_file_size.saturating_add(file.meta.compressed_size);
        new_file_list.push(file.clone());
        // metrics
        metrics::COMPACT_MERGED_FILES
            .with_label_values(&[org_id, stream_type.as_str()])
            .inc();
        metrics::COMPACT_MERGED_BYTES
            .with_label_values(&[org_id, stream_type.as_str()])
            .inc_by(file.meta.original_size as u64);
    }
    // no files need to merge
    if new_file_list.len() <= 1 && !is_match_downsampling_rule && !is_single_core_op {
        return Ok((Vec::new(), Vec::new()));
    }

    let cancel = cancel.with_diagnostics(diagnostics.map(|mut context| {
        context.inputs = new_file_list.len();
        context.original_size = new_file_size;
        context.compressed_size = new_compressed_file_size;
        context
    }));
    let cancel = &cancel;
    cancel.log_start(
        if is_single_core_heal {
            "sidecar_preflight"
        } else if is_single_core_upgrade {
            "v4_format_upgrade"
        } else if is_core_group {
            "core_preflight"
        } else {
            "flat_merge"
        },
        "pending",
    );

    // get latest version of schema
    let settings = MergeStreamSettings::load(org_id, stream_name, stream_type).await?;

    // core files: k-way merge by _timestamp without DataFusion, index
    // rebuilt from _source with the current settings. The core path plans
    // (and, for large indexed batches, refuses) BEFORE prefetching its
    // inputs, so it owns the prefetch itself.
    if is_core_group {
        let new_file_meta = fold_merge_group_meta(&new_file_list)?;
        return merge_core_group(
            thread_id,
            org_id,
            stream_type,
            stream_name,
            prefix,
            new_file_list,
            new_file_meta,
            settings,
            is_single_core_heal,
            settled,
            cancel,
            start,
        )
        .await;
    }

    // Flat files are read whole by the DataFusion merge: cache the inputs
    // under a bounded byte/request budget first.
    let deleted_files =
        prefetch_merge_inputs(thread_id, &new_file_list, false, start, cancel).await?;
    if !deleted_files.is_empty() {
        new_file_list.retain(|f| !deleted_files.contains(&f.key));
    }
    if new_file_list.len() <= 1 && !is_match_downsampling_rule {
        // Not enough healthy inputs left to merge: return an EMPTY merged
        // set so the caller releases the batch with no file_list writes.
        // Returning the batch here used to commit a PURE DELETION of every
        // input — including the healthy survivor — with no replacement
        // output (permanent loss, 2026-07-30 audit).
        return Ok((Vec::new(), Vec::new()));
    }

    // From here on new_file_list is EXACTLY the input set the merge
    // consumes; the snapshot is what the caller may delete after commit.
    let retain_file_list = new_file_list.clone();
    let new_file_meta = fold_merge_group_meta(&new_file_list)?;
    let MergeStreamSettings {
        latest_schema,
        bloom_filter_fields,
        storage_type,
        ..
    } = settings;

    // read schema from parquet file and group files by schema
    let mut schemas = HashMap::new();
    let files = new_file_list.clone();
    let mut fi = 0;
    for file in new_file_list.iter() {
        cancel.check("flat-file schema scan")?;
        fi += 1;
        log::info!(
            "[COMPACTOR:WORKER:{thread_id}:{fi}] merge small file: {}",
            file.key
        );
        let buf = file_data::get(&file.account, &file.key, None).await?;
        let file_format = FileFormat::from_extension(&file.key)
            .ok_or_else(|| anyhow::anyhow!("invalid file format: {}", file.key))?;
        let schema = match read_schema_from_bytes(file_format, &buf).await {
            Ok(schema) => schema,
            Err(e) => {
                log::error!(
                    "[COMPACTOR:WORKER:{thread_id}:{fi}] read schema error for file: {}, err: {e}",
                    file.key
                );
                return Err(e);
            }
        };
        let schema = schema
            .as_ref()
            .clone()
            .with_metadata(arrow_schema::Metadata::default());
        let schema_key = schema.hash_key();
        if !schemas.contains_key(&schema_key) {
            schemas.insert(schema_key.clone(), schema);
        }
    }

    // generate the parquet schema
    let all_fields = schemas
        .values()
        .flat_map(|s| s.fields().iter().map(|f| f.name().to_string()))
        .collect::<HashSet<_>>();
    let schema = Arc::new(latest_schema.retain(all_fields));

    // generate datafusion tables
    let trace_id = ider::generate();
    let session = config::meta::search::Session {
        id: trace_id.to_string(),
        storage_type: config::meta::search::StorageType::Memory,
        work_group: None,
        target_partitions: 2,
    };

    let tables = match TableBuilder::new()
        .sorted_by_time(true)
        .build(session, files.clone(), schema.clone())
        .await
    {
        Ok(tables) => tables,
        Err(e) => {
            log::error!("create_parquet_table err: {e}, files: {files:?}, schema: {schema:?}");
            return Err(DataFusionError::Plan(format!("create_parquet_table err: {e}")).into());
        }
    };

    // M20b: METADATA-class merges plan single-partition (see
    // compact_single_partition_sort for the prod rationale)
    let single_partition_sort = compact_single_partition_sort(stream_type);
    let merge_result = {
        cancel.check("flat-file DataFusion merge")?;
        let stream_name = stream_name.to_string();
        DATAFUSION_RUNTIME
            .spawn(async move {
                merge::merge_parquet_files(
                    stream_type,
                    &stream_name,
                    schema,
                    tables,
                    &bloom_filter_fields,
                    new_file_meta,
                    false,
                    single_partition_sort,
                )
                .await
            })
            .await?
    };
    cancel.check("flat-file upload")?;

    // clear session data
    crate::service::search::datafusion::storage::file_list::clear(&trace_id);

    let files = new_file_list.into_iter().map(|f| f.key).collect::<Vec<_>>();
    let buf = match merge_result {
        Ok(v) => v,
        Err(e) => {
            log::error!("merge_parquet_files err: {e}, files: {files:?}");
            return Err(DataFusionError::Plan(format!("merge_parquet_files err: {e}")).into());
        }
    };

    let mut new_files = Vec::new();
    match buf {
        MergeParquetResult::Single {
            buf,
            file_meta: new_file_meta,
            file_format,
        } => {
            if new_file_meta.compressed_size == 0 {
                return Err(anyhow::anyhow!(
                    "merge_parquet_files error: compressed_size is 0"
                ));
            }

            let id = ider::generate_file_name();
            let new_file_key = format!("{prefix}/{id}{}", file_format.extension());
            log::info!(
                "[COMPACTOR:WORKER:{thread_id}] merged {} files into a new file: {new_file_key}, original_size: {}, compressed_size: {}, took: {} ms",
                retain_file_list.len(),
                new_file_meta.original_size,
                new_file_meta.compressed_size,
                start.elapsed().as_millis(),
            );

            // upload file to storage
            let buf = Bytes::from(buf);
            if cfg.cache_latest_files.enabled
                && cfg.cache_latest_files.cache_parquet
                && cfg.cache_latest_files.download_from_node
            {
                infra::cache::file_data::disk::set(&new_file_key, buf.clone()).await?;
                log::debug!("merge_files {new_file_key} file_data::disk::set success");
            }

            // TODO: check how compliance will interact with org storage
            let account = storage::get_account(org_id, &new_file_key).unwrap_or_default();
            put_merged_output(
                &account,
                &new_file_key,
                buf.clone(),
                cfg.s3.feature_force_infrequent_access && storage_type.is_compliance(),
                cancel,
            )
            .await?;

            // legacy flat outputs (metrics + pre-core logs/traces parquet)
            // get no inverted index: the v1 sidecar builder was removed, and
            // index-less files are answered by the scan path
            new_files.push(FileKey::new(0, account, new_file_key, new_file_meta, false));
        }
        MergeParquetResult::Multiple {
            bufs,
            file_metas,
            file_format,
        } => {
            for (buf, file_meta) in bufs.into_iter().zip(file_metas) {
                let mut new_file_meta = file_meta;
                new_file_meta.compressed_size = buf.len() as i64;
                if new_file_meta.compressed_size == 0 {
                    return Err(anyhow::anyhow!(
                        "merge_parquet_files error: compressed_size is 0"
                    ));
                }

                let id = ider::generate_file_name();
                let new_file_key = format!("{prefix}/{id}{}", file_format.extension());

                // upload file to storage
                let buf = Bytes::from(buf);
                if cfg.cache_latest_files.enabled
                    && cfg.cache_latest_files.cache_parquet
                    && cfg.cache_latest_files.download_from_node
                {
                    infra::cache::file_data::disk::set(&new_file_key, buf.clone()).await?;
                    log::debug!("merge_files {new_file_key} file_data::disk::set success");
                }

                // TODO: check how compliance will interact with org storage
                let account = storage::get_account(org_id, &new_file_key).unwrap_or_default();
                put_merged_output(
                    &account,
                    &new_file_key,
                    buf.clone(),
                    cfg.s3.feature_force_infrequent_access && storage_type.is_compliance(),
                    cancel,
                )
                .await?;

                new_files.push(FileKey::new(0, account, new_file_key, new_file_meta, false));
            }
            log::info!(
                "[COMPACTOR:WORKER:{thread_id}] merged {} files into a new file: {:?}, original_size: {}, compressed_size: {}, took: {} ms",
                retain_file_list.len(),
                new_files.iter().map(|f| f.key.as_str()).collect::<Vec<_>>(),
                new_files.iter().map(|f| f.meta.original_size).sum::<i64>(),
                new_files
                    .iter()
                    .map(|f| f.meta.compressed_size)
                    .sum::<i64>(),
                start.elapsed().as_millis(),
            );
        }
    };

    Ok((new_files, retain_file_list))
}

/// Upload one merged object with a bounded retry (3 attempts, doubling
/// backoff): a transient object-store failure must not throw away a
/// multi-second merge — the whole merge would otherwise re-run from scratch.
async fn put_merged_output(
    account: &str,
    new_file_key: &str,
    buf: Bytes,
    compliance: bool,
    cancel: &MergeCancellation,
) -> Result<(), anyhow::Error> {
    const MAX_ATTEMPTS: usize = 3;
    let mut backoff = tokio::time::Duration::from_millis(500);
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 1..=MAX_ATTEMPTS {
        cancel.check(&format!("upload attempt {attempt} for {new_file_key}"))?;
        let ret = if compliance {
            storage::put_with_compliance(account, new_file_key, buf.clone()).await
        } else {
            storage::put(account, new_file_key, buf.clone()).await
        };
        match ret {
            Ok(()) => return Ok(()),
            Err(e) => {
                log::warn!(
                    "[COMPACTOR] upload of merged file {new_file_key} failed (attempt {attempt}/{MAX_ATTEMPTS}): {e}",
                );
                last_err = Some(e.into());
                if attempt < MAX_ATTEMPTS {
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = wait_for_merge_cancellation(cancel) => {
                            cancel.check(&format!("upload retry backoff for {new_file_key}"))?;
                        }
                    }
                    backoff *= 2;
                }
            }
        }
    }
    Err(last_err.expect("at least one upload attempt ran"))
}

/// [`put_merged_output`] for a SPOOLED merge output: stream the local file
/// to object storage (bounded multipart, no in-memory copy of the object)
/// with the same bounded retry. The spool persists across attempts, so a
/// retry re-streams from disk instead of re-running the merge.
async fn put_merged_output_file(
    account: &str,
    new_file_key: &str,
    spool: &std::path::Path,
    compliance: bool,
    cancel: &MergeCancellation,
) -> Result<(), anyhow::Error> {
    const MAX_ATTEMPTS: usize = 3;
    let mut backoff = tokio::time::Duration::from_millis(500);
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 1..=MAX_ATTEMPTS {
        cancel.check(&format!(
            "streaming upload attempt {attempt} for {new_file_key}"
        ))?;
        let ret = if compliance {
            storage::put_file_with_compliance(account, new_file_key, spool).await
        } else {
            storage::put_file(account, new_file_key, spool).await
        };
        match ret {
            Ok(()) => return Ok(()),
            Err(e) => {
                log::warn!(
                    "[COMPACTOR] streaming upload of merged file {new_file_key} failed (attempt {attempt}/{MAX_ATTEMPTS}): {e}",
                );
                last_err = Some(e.into());
                if attempt < MAX_ATTEMPTS {
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = wait_for_merge_cancellation(cancel) => {
                            cancel.check(&format!("streaming upload retry backoff for {new_file_key}"))?;
                        }
                    }
                    backoff *= 2;
                }
            }
        }
    }
    Err(last_err.expect("at least one upload attempt ran"))
}

/// Await cancellation without a permanently-running helper task. The short
/// poll is used only during bounded retry backoff; CPU-heavy loops perform
/// direct atomic checks at their natural batch/window boundaries.
pub(super) async fn wait_for_merge_cancellation(cancel: &MergeCancellation) {
    while !cancel.is_cancelled() {
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    }
}

/// Run one CPU-bound merge phase on a blocking thread. `spawn_blocking`
/// cannot be force-aborted once running: on job cancellation the shared VIX
/// token makes the phase leave at its next bounded boundary, and the task is
/// awaited so shutdown never detaches a CPU-heavy merge.
async fn run_merge_phase<T, F>(cancel: &MergeCancellation, phase: F) -> Result<T, anyhow::Error>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, anyhow::Error> + Send + 'static,
{
    let mut task = tokio::task::spawn_blocking(phase);
    let joined = tokio::select! {
        result = &mut task => result,
        _ = wait_for_merge_cancellation(cancel) => {
            cancel.cancel();
            task.await
        }
    };
    joined?
}

/// The typed refusal of a required indexed merge anywhere in `error`'s
/// cause chain (the merge phases add context on top of it).
pub(crate) fn find_indexed_merge_refusal(
    error: &anyhow::Error,
) -> Option<&crate::service::vix::core_writer::IndexedMergeRefused> {
    error.chain().find_map(|cause| {
        cause.downcast_ref::<crate::service::vix::core_writer::IndexedMergeRefused>()
    })
}
#[inline]
fn indexed_group_exceeds_global_rebuild_limit(
    stream_type: StreamType,
    all_inputs_indexed: bool,
    original_size: i64,
    compressed_size: i64,
    limits: MergeSizeLimits,
) -> bool {
    matches!(stream_type, StreamType::Logs | StreamType::Traces)
        && all_inputs_indexed
        && limits.exceeds_execution(original_size, compressed_size)
}

/// Merge one same-kind group of core `.vix` files into a single core
/// file and upload it. The inputs come through the same disk-cache ladder as
/// parquet compaction; the CPU-bound k-way merge + index rebuild
/// (`vix::core_writer::merge_core_files`) runs on a blocking thread.
///
/// Phase order for an ordinary group: PLAN over the inputs' footers (ranged
/// reads, a few hundred KiB per input) — which is where a large indexed
/// batch is refused if its fast path cannot apply — then PREFETCH the whole
/// inputs into the disk cache, then EXECUTE. Prefetching first cost the
/// fleet its whole-object downloads on every refused batch (85% of merge
/// attempts during the 2026-09-17 type-widening storm).
///
/// `force_rebuild` marks a single-file healing batch. Its sidecar-only repair
/// runs first; a required docs rewrite may use the full rebuild only while
/// both input byte measures fit the global rebuild-safe ceiling.
#[allow(clippy::too_many_arguments)]
async fn merge_core_group(
    thread_id: usize,
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    prefix: &str,
    mut new_file_list: Vec<FileKey>,
    mut new_file_meta: FileMeta,
    settings: MergeStreamSettings,
    force_rebuild: bool,
    settled: bool,
    cancel: &MergeCancellation,
    start: std::time::Instant,
) -> Result<(Vec<FileKey>, Vec<FileKey>), anyhow::Error> {
    use crate::service::vix::core_writer::{CoreMergeAttempt, CoreMergeMode};

    let cfg = get_config();
    cancel.check("core merge planning")?;
    let MergeStreamSettings {
        latest_schema,
        full_text_search_fields,
        bloom_filter_fields,
        storage_type,
    } = settings;
    let compliance = cfg.s3.feature_force_infrequent_access && storage_type.is_compliance();

    if force_rebuild {
        // A healing batch reads its single input whole (derivation scan):
        // prefetch first. A heal whose only file vanished has nothing left
        // to rebuild — cache_remote_files already removed it from the
        // file_list.
        let deleted_files =
            prefetch_merge_inputs(thread_id, &new_file_list, true, start, cancel).await?;
        if !deleted_files.is_empty() {
            new_file_list.retain(|f| !deleted_files.contains(&f.key));
        }
        if new_file_list.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        new_file_meta = fold_merge_group_meta(&new_file_list)?;
    }

    let all_inputs_indexed = new_file_list.iter().all(|file| file.meta.index_size > 0);
    let all_inputs_index_off = new_file_list.iter().all(|file| file.meta.index_size == 0);
    let input_compressed_size = new_file_list.iter().fold(0_i64, |total, file| {
        total.saturating_add(file.meta.compressed_size)
    });
    let limits = cfg.compact.merge_size_limits();
    let exceeds_global_rebuild_limit = indexed_group_exceeds_global_rebuild_limit(
        stream_type,
        all_inputs_indexed,
        new_file_meta.original_size,
        input_compressed_size,
        limits,
    );
    let defer_index = should_defer_index_on_core_merge(
        settled,
        force_rebuild,
        new_file_list.len(),
        all_inputs_index_off,
        new_file_meta.original_size,
        input_compressed_size,
        limits,
        (cfg.compact.defer_index_max_mb as i64).saturating_mul(1024 * 1024),
    );
    let input_original_bytes = new_file_meta.original_size.max(0) as usize;

    // A single-file healing batch rewrites only an immutable, uniquely
    // generation-addressed `.vxi` sidecar. The data object remains untouched
    // and CAS publication updates the existing file_list row. Only a heal
    // that genuinely rewrites docs falls through to the whole-file rebuild.
    if force_rebuild && new_file_list.len() == 1 {
        let healed = sidecar_only_heal(
            thread_id,
            org_id,
            stream_type,
            stream_name,
            &new_file_list[0],
            Arc::clone(&latest_schema),
            full_text_search_fields.clone(),
            bloom_filter_fields.clone(),
            compliance,
            cancel,
            start,
        )
        .await?;
        if healed {
            // healed in place: release the batch with no file_list events
            // (the row update + broadcast already happened)
            return Ok((Vec::new(), Vec::new()));
        }
    }
    if force_rebuild && exceeds_global_rebuild_limit {
        return Err(anyhow::anyhow!(
            "[COMPACTOR:WORKER:{thread_id}] refusing oversized indexed log/trace rebuild after \
             sidecar-only healing required a docs rewrite: inputs={}, original_size={}, \
             compressed_size={}, original_rebuild_limit={}, compressed_rebuild_limit={}",
            new_file_list.len(),
            new_file_meta.original_size,
            input_compressed_size,
            cfg.compact.max_file_size,
            cfg.compact.merge_size_limits().execution_compressed_limit(),
        ));
    }

    // The merge reads its inputs by RANGE through the cache ladder
    // (memory/disk cache first — the prefetch below fills the disk cache
    // before the heavy phases — with transparent remote fallback if the
    // cache evicts a file mid-merge): input files are never materialized
    // whole in memory. The ranged source is the healing probe's,
    // fetch-metered under `compact`; for `.vix` files `compressed_size` is
    // the exact object size.
    let handle = tokio::runtime::Handle::current();
    let inputs: Vec<crate::service::vix::core_writer::MergeInput> = new_file_list
        .iter()
        .map(|file| {
            let source: Arc<dyn vortex_index::VixRangeSource> = Arc::new(HealProbeRangeSource {
                account: file.account.clone(),
                location: object_store::path::Path::from(file.key.as_str()),
                size: file.meta.compressed_size as u64,
                handle: handle.clone(),
                cancel: Some(cancel.clone()),
            });
            // v3 split: the index sidecar is its own object; index_size is
            // its exact size and 0 means no sidecar (docs-only rebuild).
            let index_source: Option<Arc<dyn vortex_index::VixRangeSource>> =
                config::vix_sidecar_key(&file.key, file.meta.index_generation)
                    .filter(|_| file.meta.index_size > 0)
                    .map(|sidecar_key| {
                        Arc::new(HealProbeRangeSource {
                            account: file.account.clone(),
                            location: object_store::path::Path::from(sidecar_key.as_str()),
                            size: file.meta.index_size as u64,
                            handle: handle.clone(),
                            cancel: Some(cancel.clone()),
                        }) as Arc<dyn vortex_index::VixRangeSource>
                    });
            (file.key.clone(), source, index_source)
        })
        .collect();

    // A group whose indexed inputs exceed the target on either byte measure
    // (only a healing single file can) must not fall back to a full rebuild:
    // it either merges through the dictionary passthrough or is refused above.
    let require_indexed_merge = !force_rebuild && exceeds_global_rebuild_limit;

    let merge_started = std::time::Instant::now();
    let vix_cancellation = cancel.vix_token();
    let first_attempt: Result<CoreMergeAttempt, anyhow::Error> = if force_rebuild {
        // Known rebuilds acquire memory before their blocking controller
        // starts.
        let permit = acquire_vix_rebuild_memory(
            cancel,
            input_original_bytes,
            "forced rebuild memory admission",
        )
        .await?;
        cancel.check("core merge controller phase")?;
        run_merge_phase(cancel, move || {
            crate::service::vix::core_writer::merge_core_files_rebuild_admitted_with_cancellation(
                stream_type,
                &inputs,
                &latest_schema,
                &full_text_search_fields,
                &bloom_filter_fields,
                &vix_cancellation,
                permit,
            )
            .map(CoreMergeAttempt::Complete)
        })
        .await
    } else {
        let mode = if require_indexed_merge {
            CoreMergeMode::IndexedOnly
        } else if defer_index {
            CoreMergeMode::IndexOff
        } else {
            CoreMergeMode::Automatic
        };
        // PLAN: footers only. A refused large indexed batch returns here,
        // before any whole-object download.
        cancel.check("core merge preflight")?;
        let preflight = {
            let latest_schema = Arc::clone(&latest_schema);
            let vix_cancellation = vix_cancellation.clone();
            run_merge_phase(cancel, move || {
                crate::service::vix::core_writer::preflight_core_merge(
                    stream_type,
                    inputs,
                    latest_schema,
                    full_text_search_fields,
                    bloom_filter_fields,
                    vix_cancellation,
                    mode,
                )
            })
            .await
        };
        match preflight {
            Err(error) => Err(error),
            Ok(preflight) => {
                // PREFETCH: the heavy phases read every input byte, and a
                // whole-object download into the disk cache beats thousands
                // of ranged GETs. An input that vanished meanwhile has lost
                // its file_list row already; the planned state covers the
                // full set, so the retry re-plans over the survivors.
                let deleted_files =
                    prefetch_merge_inputs(thread_id, &new_file_list, true, start, cancel).await?;
                if !deleted_files.is_empty() {
                    return Err(anyhow::anyhow!(
                        "{} merge input object(s) vanished during prefetch ({:?}); their \
                         file_list rows were removed, the job retry claims only survivors",
                        deleted_files.len(),
                        deleted_files,
                    ));
                }
                // EXECUTE (fast path, or a prepared rebuild continuation).
                cancel.check("core merge controller phase")?;
                run_merge_phase(cancel, move || {
                    crate::service::vix::core_writer::execute_core_merge(preflight)
                })
                .await
            }
        }
    };
    // From here on new_file_list is EXACTLY the input set the merge
    // consumes; the snapshot is what the caller may delete after commit.
    let retain_file_list = new_file_list;

    let merge_result = match first_attempt {
        Ok(CoreMergeAttempt::Complete(result)) => Ok(result),
        Ok(CoreMergeAttempt::NeedsRebuild(prepared)) => {
            // Automatic merges that discover a rebuild acquire memory before
            // starting the fallback controller.
            let rebuild_permit = if prepared.requires_memory_admission() {
                // Index-off merges write docs only (no postings RAM), so admit
                // them through the RSS-gated small lane instead of queuing
                // behind multi-GB inverted-index rebuilds.
                let admission_bytes = if defer_index { 0 } else { input_original_bytes };
                Some(
                    acquire_vix_rebuild_memory(
                        cancel,
                        admission_bytes,
                        "fallback rebuild memory admission",
                    )
                    .await?,
                )
            } else {
                None
            };
            cancel.check("fallback rebuild controller phase")?;
            run_merge_phase(cancel, move || {
                crate::service::vix::core_writer::execute_prepared_core_rebuild(
                    prepared,
                    rebuild_permit,
                )
            })
            .await
        }
        Err(error) => Err(error),
    };

    let result = match merge_result {
        Ok(result) => result,
        Err(e) => {
            if let Some(refused) = find_indexed_merge_refusal(&e) {
                // Input-bound: the same batch fails identically until a heal
                // or a settings change touches its inputs. Count it (the
                // worker backs the job off on this error class) and name
                // the inputs once, at warn — the batch-level ERROR follows.
                metrics::COMPACT_MERGE_REFUSED
                    .with_label_values(&[org_id, stream_type.as_str(), stream_name])
                    .inc();
                log::warn!(
                    "[COMPACTOR:WORKER:{thread_id}] {org_id}/{stream_type}/{stream_name}: \
                     required indexed merge refused before any docs read over {} inputs under \
                     {prefix} ({:#}); the job backs off before retrying",
                    retain_file_list.len(),
                    refused.reason(),
                );
                return Err(e);
            }
            // M19: a mid-merge range fetch hitting an externally deleted
            // object (S3 lifecycle expiry) would otherwise fail EVERY retry
            // of this job forever — the not-found path above only runs when
            // the disk-cache pre-download runs (it is skipped for local
            // storage / over-skip_size batches, and a cached file can be
            // evicted mid-merge). Reconcile here: HEAD each input and remove
            // the file_list row (and object pair, idempotent) of every
            // vanished one, then fail the job — its retry claims only
            // surviving rows.
            if storage::is_not_found_error(&e) {
                let removed = reconcile_missing_merge_inputs(&retain_file_list).await;
                if removed > 0 {
                    log::warn!(
                        "[COMPACTOR:WORKER:{thread_id}] {org_id}/{stream_type}/{stream_name}: merge failed on a missing object; removed {removed} file_list rows of {} inputs whose objects are gone (deleted externally), the job retry proceeds without them",
                        retain_file_list.len(),
                    );
                }
            }
            return Err(e);
        }
    };
    let merge_shape = if result.used_index_merge {
        "index_merge"
    } else if result.docs_passthrough_inputs > 0 {
        "docs_copy_rebuild"
    } else if result.terms_from_columns {
        "column_rebuild"
    } else {
        "source_rebuild"
    };
    metrics::COMPACT_VIX_PHASE_DURATION
        .with_label_values(&["merge", merge_shape])
        .observe(merge_started.elapsed().as_secs_f64());
    cancel.check("core merge upload")?;

    // Compaction-time cleansing: the merge DROPS stored rows whose
    // `_timestamp` is degenerate (<= 0) — pre-guard-era files hide such
    // rows behind healthy-looking file_list metadata, so only a data read
    // (i.e. a merge) can find them, and without cleansing every merge
    // touching one fails the writer's finish guard forever. ONE loud WARN +
    // counter per merge output.
    if result.dropped_rows > 0 {
        metrics::COMPACT_DROPPED_ZERO_TS_ROWS
            .with_label_values(&[org_id, stream_type.as_str(), stream_name])
            .inc_by(result.dropped_rows);
        if result.stats.row_count == 0 {
            // Every input row was poison: there is nothing to write. Commit
            // the merge as "inputs deleted, no output file" — the caller's
            // event loop pushes only the input deletes (empty new_files is
            // the supported shape: keys are filtered on emptiness), and
            // batch_process handles a delete-only batch (the adds INSERT is
            // skipped entirely), moving the inputs to file_list_deleted for
            // GC. Uploading the zero-row file instead would publish a
            // useless object with a records=0 meta.
            log::warn!(
                "[COMPACTOR:WORKER:{thread_id}] {org_id}/{stream_type}/{stream_name}: every row \
                 of {} input core files under {prefix} carries a degenerate _timestamp <= 0 \
                 ({} rows dropped by cleansing); deleting the inputs with no merged output",
                retain_file_list.len(),
                result.dropped_rows,
            );
            return Ok((Vec::new(), retain_file_list));
        }
        log::warn!(
            "[COMPACTOR:WORKER:{thread_id}] {org_id}/{stream_type}/{stream_name}: dropped {} \
             rows with a degenerate _timestamp <= 0 while merging {} core files under {prefix} \
             (pre-guard stored data cleansed at compaction)",
            result.dropped_rows,
            retain_file_list.len(),
        );
        // the folded input metas counted the dropped rows; align records so
        // the meta fold below sees agreement (its WARN stays an anomaly
        // signal for genuine meta-vs-data divergence)
        new_file_meta.records -= result.dropped_rows as i64;
    }

    // sizes + the authoritative records/min_ts/max_ts from the DATA the
    // merge wrote, not from the inputs' file_list rows — inputs with
    // degenerate ranges (min_ts = 0 from the historical WAL-meta bug) would
    // otherwise poison the merged row, while re-deriving here heals them at
    // compaction. A meta that is STILL degenerate errors here: failing the
    // merge (the job returns to pending) beats committing a row that
    // poisons pruning and wedges the file_list write.
    crate::service::vix::core_writer::apply_core_stats_to_meta(
        &mut new_file_meta,
        result.output.len() as usize,
        &result.stats,
        &format!("[COMPACTOR:WORKER:{thread_id}] {prefix}"),
    )?;
    if new_file_meta.compressed_size == 0 {
        return Err(anyhow::anyhow!(
            "merge_core_files error: compressed_size is 0"
        ));
    }

    let id = ider::generate_file_name();
    let new_file_key = format!("{prefix}/{id}{}", FileFormat::Vix.extension());
    log::info!(
        "[COMPACTOR:WORKER:{thread_id}] merged {} core files into a new file: {new_file_key}, original_size: {}, compressed_size: {}, index_merge: {}, docs_passthrough: {}, concat_order: {}, terms_from_columns: {}, order_entries: {}, staged_empty_arrays: {}, interleaved_columns: {}, took: {} ms",
        retain_file_list.len(),
        new_file_meta.original_size,
        new_file_meta.compressed_size,
        result.used_index_merge,
        result.docs_passthrough_inputs,
        result.concat_order,
        result.terms_from_columns,
        result.perf.order_entries_materialized,
        result.perf.staged_empty_arrays,
        result.perf.interleaved_columns,
        start.elapsed().as_millis(),
    );

    // Upload to storage (the core file is the data file: cache_parquet
    // gates the local-cache copy, exactly like a merged parquet object).
    // Production merges SPOOL the container to the data volume — the
    // upload streams from the spool file and the merged multi-GB object
    // never resides in RAM; the spool deletes when `result.output` drops.
    let account = storage::get_account(org_id, &new_file_key).unwrap_or_default();
    let cache_locally = cfg.cache_latest_files.enabled
        && cfg.cache_latest_files.cache_parquet
        && cfg.cache_latest_files.download_from_node;
    match &result.output {
        VixOutput::Bytes(_) => {
            // SPOOL-ALWAYS (H3/§7): build_merge_plan sets output_spool_dir
            // unconditionally, so a merge output arriving in RAM means the
            // invariant drifted — alarm in debug builds, and in release
            // refuse the buffered upload arm for anything beyond a trivial
            // buffer: spool it to the scratch dir and stream (the same
            // multipart put_file the spooled arm uses).
            debug_assert!(
                false,
                "merge output arrived in RAM ({} bytes): build_merge_plan must spool merge \
                 outputs",
                result.output.len()
            );
            let buf = Bytes::from(result.output.to_bytes()?);
            if buf.len() as u64 >= BUFFERED_UPLOAD_MAX_BYTES {
                let scratch = std::path::Path::new(&cfg.common.data_dir).join("vix_spill");
                tokio::fs::create_dir_all(&scratch).await?;
                let spool = scratch.join(format!("{}.upload.spool", ider::generate()));
                tokio::fs::write(&spool, &buf).await?;
                drop(buf);
                let ret = async {
                    if cache_locally {
                        infra::cache::file_data::disk::set_from_local_file(&new_file_key, &spool)
                            .await?;
                    }
                    put_merged_output_file(&account, &new_file_key, &spool, compliance, cancel)
                        .await
                }
                .await;
                let _ = tokio::fs::remove_file(&spool).await;
                ret?;
            } else {
                if cache_locally {
                    infra::cache::file_data::disk::set(&new_file_key, buf.clone()).await?;
                    log::debug!("merge_files {new_file_key} file_data::disk::set success");
                }
                put_merged_output(&account, &new_file_key, buf, compliance, cancel).await?;
            }
        }
        VixOutput::Spooled { .. } => {
            let spool = result
                .output
                .spool_path()
                .expect("spooled output has a path");
            if cache_locally {
                // file-to-file copy: the merged object never transits RAM
                // (the pre-M3 read-back buffered the whole object)
                infra::cache::file_data::disk::set_from_local_file(&new_file_key, spool).await?;
                log::debug!("merge_files {new_file_key} file_data::disk::set success");
            }
            put_merged_output_file(&account, &new_file_key, spool, compliance, cancel).await?;
        }
    }
    drop(result.output);

    // Ordinary merge outputs always publish generation zero. The data object
    // and canonical `.vxi` sidecar are uploaded before the file_list row
    // commits, so a crash leaves only rowless generation-zero orphans.
    new_file_meta.index_generation = 0;
    if let Some(index_bytes) = result.index {
        let sidecar_key = config::vix_sidecar_key(&new_file_key, 0)
            .expect("merge outputs are .vix keys by construction");
        debug_assert_eq!(index_bytes.len() as u64, new_file_meta.index_size as u64);
        let buf = Bytes::from(index_bytes);
        if cache_locally {
            infra::cache::file_data::disk::set(&sidecar_key, buf.clone()).await?;
        }
        put_merged_output(&account, &sidecar_key, buf, compliance, cancel).await?;
    }

    Ok((
        vec![FileKey::new(0, account, new_file_key, new_file_meta, false)],
        retain_file_list,
    ))
}

/// Execute a sidecar-only heal for one core file. Rebuilt bytes always use a
/// fresh immutable generation, and CAS publication atomically retires the
/// previous sidecar.
#[allow(clippy::too_many_arguments)]
async fn sidecar_only_heal(
    thread_id: usize,
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    file: &FileKey,
    latest_schema: Arc<Schema>,
    full_text_search_fields: Vec<String>,
    bloom_filter_fields: Vec<String>,
    compliance: bool,
    cancel: &MergeCancellation,
    start: std::time::Instant,
) -> Result<bool, anyhow::Error> {
    use crate::service::vix::core_writer::rebuild_core_file_sidecar_admitted_with_cancellation;

    cancel.check("sidecar heal planning")?;

    let handle = tokio::runtime::Handle::current();
    let source: Arc<dyn vortex_index::VixRangeSource> = Arc::new(HealProbeRangeSource {
        account: file.account.clone(),
        location: object_store::path::Path::from(file.key.as_str()),
        size: file.meta.compressed_size as u64,
        handle: handle.clone(),
        cancel: Some(cancel.clone()),
    });
    let previous_sidecar_key = config::vix_sidecar_key(&file.key, file.meta.index_generation)
        .filter(|_| file.meta.index_size > 0);
    let index_source: Option<Arc<dyn vortex_index::VixRangeSource>> =
        previous_sidecar_key.as_ref().map(|sidecar_key| {
            Arc::new(HealProbeRangeSource {
                account: file.account.clone(),
                location: object_store::path::Path::from(sidecar_key.as_str()),
                size: file.meta.index_size as u64,
                handle,
                cancel: Some(cancel.clone()),
            }) as Arc<dyn vortex_index::VixRangeSource>
        });
    let input = (file.key.clone(), source, index_source);
    let rebuild_permit =
        acquire_vix_rebuild_memory(
            cancel,
            file.meta.original_size.max(0) as usize,
            "sidecar rebuild memory admission",
        )
        .await?;
    let vix_cancellation = cancel.vix_token();
    let mut heal_task = tokio::task::spawn_blocking(move || {
        rebuild_core_file_sidecar_admitted_with_cancellation(
            stream_type,
            &input,
            &latest_schema,
            &full_text_search_fields,
            &bloom_filter_fields,
            &vix_cancellation,
            rebuild_permit,
        )
    });
    let heal_join = tokio::select! {
        result = &mut heal_task => result,
        _ = wait_for_merge_cancellation(cancel) => {
            cancel.cancel();
            heal_task.await
        }
    };
    let outcome = heal_join??;
    cancel.check("sidecar heal upload")?;
    let published = publish_sidecar_generation(
        thread_id,
        org_id,
        stream_type,
        stream_name,
        file,
        outcome,
        compliance,
        "healed",
    )
    .await?;
    if published {
        log::info!(
            "[COMPACTOR:WORKER:{thread_id}] {org_id}/{stream_type}/{stream_name}: sidecar-only \
             heal of {} took {} ms",
            file.key,
            start.elapsed().as_millis(),
        );
    }
    Ok(published)
}

/// Publish one rebuilt sidecar as a NEW immutable index generation of `file`
/// (shared by the sidecar-only heal and the layout repack): stage a
/// generation ticket, create-only upload under the generation's key, CAS the
/// file_list row to it (re-pending `bloom_ver = 0`), invalidate this node's
/// caches and broadcast. `Ok(false)` = the outcome needs a docs rewrite (the
/// caller takes the whole-file path); `Ok(true)` otherwise — including a
/// lost CAS, whose unpublished object is discarded.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_sidecar_generation(
    thread_id: usize,
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    file: &FileKey,
    outcome: crate::service::vix::core_writer::SidecarHealOutcome,
    compliance: bool,
    verb: &str,
) -> Result<bool, anyhow::Error> {
    use crate::service::vix::core_writer::SidecarHealOutcome;

    let cfg = get_config();
    // Candidate cleanup and previous-generation retirement both wait beyond
    // the longest configured reader lifetime; the ordinary deletion delay
    // adds the final scheduling margin.
    let limits = &cfg.limit;
    let reader_timeout_secs = limits
        .query_timeout
        .max(limits.query_querier_timeout)
        .max(limits.query_ingester_timeout)
        .max(limits.search_job_timeout.max(0) as u64);
    let reader_grace_micros = i64::try_from(reader_timeout_secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000_000);
    let retired_at = config::utils::time::now_micros().saturating_add(reader_grace_micros);

    let (new_index_size, new_generation, unpublished_sidecar_key) = match outcome {
        SidecarHealOutcome::NeedsDocsRewrite(reason) => {
            log::info!(
                "[COMPACTOR:WORKER:{thread_id}] {org_id}/{stream_type}/{stream_name}: \
                 sidecar-only rebuild of {} needs a docs rewrite ({reason}); taking the \
                 whole-file rebuild",
                file.key,
            );
            return Ok(false);
        }
        SidecarHealOutcome::Rebuilt { index, stats } => {
            debug_assert_eq!(index.len() as u64, stats.index_size);
            let index_size = index.len() as i64;
            let index = Bytes::from(index);
            const MAX_GENERATION_UPLOAD_ATTEMPTS: usize = 8;
            let mut uploaded = None;
            for attempt in 1..=MAX_GENERATION_UPLOAD_ATTEMPTS {
                let generation = infra_file_list::stage_index_generation(file, retired_at).await?;
                let sidecar_key =
                    config::vix_sidecar_key(&file.key, generation).ok_or_else(|| {
                        anyhow::anyhow!(
                            "healing batch has invalid sidecar identity: {} generation {}",
                            file.key,
                            generation
                        )
                    })?;
                match storage::put_if_absent(&file.account, &sidecar_key, index.clone(), compliance)
                    .await
                {
                    Ok(()) => {
                        uploaded = Some((generation, sidecar_key));
                        break;
                    }
                    Err(object_store::Error::AlreadyExists { .. }) => {
                        // This key was not created by the confirmed request.
                        // Never delete a pre-existing object on a collision.
                        // Retire only our exact reservation before retrying.
                        infra_file_list::batch_remove_deleted(&[FileKey::new(
                            generation,
                            file.account.clone(),
                            file.key.clone(),
                            FileMeta::default(),
                            false,
                        )])
                        .await?;
                        log::warn!(
                            "[COMPACTOR:WORKER:{thread_id}] immutable sidecar generation \
                             collision for {sidecar_key} (attempt \
                             {attempt}/{MAX_GENERATION_UPLOAD_ATTEMPTS}); minting another"
                        );
                    }
                    Err(e) => {
                        log::error!(
                            "[COMPACTOR:WORKER:{thread_id}] create-only upload outcome for \
                             {sidecar_key} is not confirmed; the staged cleanup intent remains \
                             armed and no metadata was published: {e}"
                        );
                        return Err(e.into());
                    }
                }
            }
            let (generation, sidecar_key) = uploaded.ok_or_else(|| {
                anyhow::anyhow!(
                    "could not allocate a unique immutable sidecar key for {} after {} attempts",
                    file.key,
                    MAX_GENERATION_UPLOAD_ATTEMPTS
                )
            })?;
            (index_size, generation, Some(sidecar_key))
        }
        // Generation remains the state identity even when no sidecar object
        // is active, preventing an indexless ABA transition.
        SidecarHealOutcome::DropSidecar => {
            let generation = infra_file_list::stage_index_generation(file, retired_at).await?;
            (0, generation, None)
        }
    };

    // Finish publication after upload even if the merge lease is cancelled.
    // CAS must consume the still-staged generation ticket; a cleanup claim
    // or changed source row makes publication lose without exposing bytes.
    // Start the old generation's grace after upload; time spent creating the
    // replacement must not shorten an in-flight reader's remaining window.
    let retired_at = config::utils::time::now_micros().saturating_add(reader_grace_micros);
    let published =
        infra_file_list::publish_index_generation(file, new_index_size, new_generation, retired_at)
            .await?;
    if !published {
        if let Some(sidecar_key) = unpublished_sidecar_key.as_deref()
            && let Err(delete_error) = storage::delete(&file.account, sidecar_key).await
        {
            log::warn!(
                "[COMPACTOR:WORKER:{thread_id}] sidecar rebuild CAS loser {} could not be \
                 deleted immediately; its staged cleanup intent remains armed: {delete_error}",
                sidecar_key,
            );
        }
        log::info!(
            "[COMPACTOR:WORKER:{thread_id}] {org_id}/{stream_type}/{stream_name}: \
             sidecar-only rebuild CAS lost for {} at generation {}; discarded unpublished \
             generation {new_generation}",
            file.key,
            file.meta.index_generation,
        );
        return Ok(true);
    }

    let mut updated = file.clone();
    updated.meta.index_size = new_index_size;
    updated.meta.index_generation = new_generation;
    updated.meta.bloom_ver = 0;
    updated.deleted = false;

    // Broadcast intentionally skips the publishing node. A combined
    // compactor+querier must therefore invalidate its own metadata and VIX
    // caches before notifying peers; otherwise follower requests on this
    // process can keep resolving the retired generation.
    if LOCAL_NODE.is_querier() {
        if !cfg.common.local_mode
            && let Err(e) = infra_file_list::LOCAL_CACHE.remove(&file.key).await
        {
            log::error!(
                "[COMPACTOR:WORKER:{thread_id}] local file-list cache invalidation for {} \
                 failed after generation publish: {e}",
                file.key
            );
        }
        ::search::vix::reader_cache::GLOBAL_CACHE.remove(&file.key);
        ::search::vix::cache::GLOBAL_CACHE.remove_file_entries(std::iter::once(file.key.as_str()));
    }

    if let Err(e) = db::file_list::broadcast::send(std::slice::from_ref(&updated)).await {
        log::error!(
            "[COMPACTOR:WORKER:{thread_id}] sidecar rebuild broadcast for {} failed: {e}",
            file.key,
        );
    }

    log::info!(
        "[COMPACTOR:WORKER:{thread_id}] {org_id}/{stream_type}/{stream_name}: {verb} {} \
         sidecar-only: data key unchanged, index_size {} -> {new_index_size}, generation {} -> \
         {new_generation}",
        file.key,
        file.meta.index_size,
        file.meta.index_generation,
    );
    Ok(true)
}

/// One stored `.vix` object opened by byte ranges through the compactor's
/// cache ladder (`infra::cache::storage::get_range`: memory/disk cache
/// first, then the remote store) — the healing probe's IO. `vortex_index`
/// polls fetch futures on its own single-thread executor (no tokio
/// reactor), so the real IO runs on the captured tokio handle and hands the
/// result back over a oneshot channel; every fetch is bounded by
/// `ZO_VIX_FETCH_TIMEOUT` and ticks the `vix_fetch_*` metrics under the
/// `compact` label.
pub(crate) struct HealProbeRangeSource {
    pub(crate) account: String,
    pub(crate) location: object_store::path::Path,
    pub(crate) size: u64,
    pub(crate) handle: tokio::runtime::Handle,
    pub(crate) cancel: Option<MergeCancellation>,
}

impl vortex_index::VixRangeSource for HealProbeRangeSource {
    fn len(&self) -> u64 {
        self.size
    }

    fn fetch(
        &self,
        range: std::ops::Range<u64>,
    ) -> futures::future::BoxFuture<'static, anyhow::Result<Bytes>> {
        use futures::FutureExt;
        if self
            .cancel
            .as_ref()
            .is_some_and(MergeCancellation::is_cancelled)
        {
            return futures::future::ready(Err(anyhow::anyhow!(
                "vix range fetch of {} cancelled before request",
                self.location,
            )))
            .boxed();
        }
        let account = self.account.clone();
        let location = self.location.clone();
        let cancel = self.cancel.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handle.spawn(async move {
            let fut = infra::cache::storage::get_range(&account, &location, range);
            let timeout_secs = get_config().limit.vix_fetch_timeout;
            let fetch = async move {
                if timeout_secs > 0 {
                    match tokio::time::timeout(std::time::Duration::from_secs(timeout_secs), fut)
                        .await
                    {
                        Ok(result) => result.map_err(anyhow::Error::from),
                        Err(_) => Err(anyhow::anyhow!(
                            "vix range fetch timed out after {timeout_secs}s (ZO_VIX_FETCH_TIMEOUT)"
                        )),
                    }
                } else {
                    fut.await.map_err(anyhow::Error::from)
                }
            };
            let result = match cancel {
                Some(cancel) => tokio::select! {
                    result = fetch => result,
                    _ = wait_for_merge_cancellation(&cancel) => Err(anyhow::anyhow!(
                        "vix range fetch cancelled during request"
                    )),
                },
                None => fetch.await,
            };
            if let Ok(bytes) = &result {
                metrics::VIX_FETCH_COUNT_TOTAL
                    .with_label_values(&["compact"])
                    .inc();
                metrics::VIX_FETCH_BYTES_TOTAL
                    .with_label_values(&["compact"])
                    .inc_by(bytes.len() as u64);
            }
            // the receiver may be gone (probe abandoned); nothing to do then
            let _ = tx.send(result);
        });
        async move {
            rx.await
                .map_err(|_| anyhow::anyhow!("range fetch task was cancelled"))?
        }
        .boxed()
    }

    fn describe(&self) -> String {
        self.location.to_string()
    }
}

/// Classify one core file against the stream schema/settings snapshot using
/// the merge paths' capability checks. A repair reason schedules a singleton
/// healing batch; a current file needs only container metadata reads. The
/// caller decides whether this repair also defers a dependent merge.
async fn single_core_file_heal_status(
    stream_type: StreamType,
    file: &FileKey,
    latest_schema: Arc<Schema>,
    full_text_search_fields: Vec<String>,
    bloom_filter_fields: Vec<String>,
    allow_format_upgrade: bool,
    cancel: &MergeCancellation,
) -> Result<crate::service::vix::core_writer::CoreFileStatus, anyhow::Error> {
    use crate::service::vix::core_writer::classify_core_file_with_upgrade_policy;

    cancel.check("index repair probe")?;
    let handle = tokio::runtime::Handle::current();
    let source: Arc<dyn vortex_index::VixRangeSource> = Arc::new(HealProbeRangeSource {
        account: file.account.clone(),
        location: object_store::path::Path::from(file.key.as_str()),
        // a .vix FileMeta's compressed_size is the exact DATA-object size
        size: file.meta.compressed_size as u64,
        handle: handle.clone(),
        cancel: Some(cancel.clone()),
    });
    // v3 split: the term dictionary lives in the `.vxi` sidecar
    // (index_size = its exact size; 0 = no sidecar, classify routes such
    // files to the rebuild)
    let index_source: Option<Arc<dyn vortex_index::VixRangeSource>> =
        config::vix_sidecar_key(&file.key, file.meta.index_generation)
            .filter(|_| file.meta.index_size > 0)
            .map(|sidecar_key| {
                Arc::new(HealProbeRangeSource {
                    account: file.account.clone(),
                    location: object_store::path::Path::from(sidecar_key.as_str()),
                    size: file.meta.index_size as u64,
                    handle,
                    cancel: Some(cancel.clone()),
                }) as Arc<dyn vortex_index::VixRangeSource>
            });
    let key = file.key.clone();
    let mut task = tokio::task::spawn_blocking(move || {
        classify_core_file_with_upgrade_policy(
            stream_type,
            &key,
            source,
            index_source,
            &latest_schema,
            &full_text_search_fields,
            &bloom_filter_fields,
            allow_format_upgrade,
        )
    });
    let status = tokio::select! {
        result = &mut task => result,
        _ = wait_for_merge_cancellation(cancel) => {
            cancel.cancel();
            task.await
        }
    }??;
    cancel.check("index repair probe")?;
    Ok(status)
}

/// Build the file_list commit events for one merged batch: adds for the
/// non-empty new files plus deletes for EXACTLY the inputs whose rows made
/// it into the merged output. Batch inputs that were skipped (size-mismatch
/// downloads, size-budget cuts, lone survivors) must not be passed in
/// `merged_files` — they stay live and retry on a later cycle. An empty
/// result means the batch is released with no file_list writes at all.
fn build_commit_events(new_files: Vec<FileKey>, merged_files: &[FileKey]) -> Vec<FileKey> {
    let mut events = Vec::with_capacity(new_files.len() + merged_files.len());
    for new_file in new_files {
        if !new_file.key.is_empty() {
            events.push(new_file);
        }
    }
    for file in merged_files {
        events.push(FileKey {
            deleted: true,
            selection: None,
            row_group_size: None,
            ..file.clone()
        });
    }
    events.sort_by(|a, b| a.key.cmp(&b.key));
    events
}

/// Outcome of one fenced batch commit.
enum FencedCommit {
    /// ownership confirmed, events written
    Committed,
    /// the fence hit zero rows: the job is not (node, Running) anymore —
    /// nothing was written and the caller must discard the merge result
    LeaseLost,
}

/// Commit one merged batch's file_list events ONLY while `node` still owns
/// the RUNNING job row (defense in depth for the heartbeat lease,
/// 2026-07-30 audit): a single conditional UPDATE on file_list_jobs decides
/// it. `Err` means the fence query or the write failed — with the fence
/// query failed nothing was written; with the write failed ownership WAS
/// confirmed and the normal fail-the-job retry path applies.
async fn commit_batch_if_owner(
    job_id: i64,
    node: &str,
    lease_generation: i64,
    org_id: &str,
    stream_type: StreamType,
    events: &[FileKey],
) -> Result<FencedCommit, anyhow::Error> {
    let owned = infra_file_list::touch_job_lease(
        job_id,
        node,
        lease_generation,
        FileListJobStatus::Running,
    )
    .await
    .map_err(|e| {
        anyhow::anyhow!(
            "generation fence for job {job_id} generation {lease_generation} failed (commit discarded): {e}"
        )
    })?;
    if !owned {
        return Ok(FencedCommit::LeaseLost);
    }
    write_file_list(org_id, stream_type, events).await?;
    Ok(FencedCommit::Committed)
}

async fn write_file_list(
    org_id: &str,
    stream_type: StreamType,
    events: &[FileKey],
) -> Result<(), anyhow::Error> {
    if events.is_empty() {
        return Ok(());
    }

    let del_items = events
        .iter()
        .filter(|event| event.deleted)
        .map(|event| FileListDeleted {
            id: 0,
            account: event.account.clone(),
            file: event.key.clone(),
            index_file: false,
            flattened: event.meta.flattened,
            index_generation: event.meta.index_generation,
        })
        .collect::<Vec<_>>();

    // Commit to the DB with BOUNDED retries and doubling backoff. A
    // DETERMINISTIC error (SQL syntax error, our own meta validation —
    // `Error::is_deterministic_db_error`) bails immediately: retrying can
    // never succeed, and the old blind 1s loop kept whole worker pools
    // wedged re-running the same failing statement. On exhaustion (or bail)
    // the caller fails the merge job, which returns to pending via the job
    // system instead of spinning the worker.
    const MAX_ATTEMPTS: usize = 5;
    let cfg = get_config();
    let mut success = false;
    let mut mark_deleted_done = false;
    let mut last_error: Option<infra::errors::Error> = None;
    let mut backoff = tokio::time::Duration::from_secs(1);
    let created_at = config::utils::time::now_micros();
    let delete_only = del_items.len() == events.len();
    if delete_only {
        // All-poison merges have no replacement output. Move their rows and
        // exact sidecar generations into the deletion outbox in one
        // transaction, so an outcome-ambiguous commit cannot lose cleanup.
        match infra_file_list::retire_files(events, FileListBookKeepMode::Deleted, created_at).await
        {
            Ok(()) => success = true,
            Err(e) => last_error = Some(e),
        }
    } else {
        for attempt in 1..=MAX_ATTEMPTS {
            if attempt > 1 {
                tokio::time::sleep(backoff).await;
                backoff *= 2;
            }
            if !mark_deleted_done {
                if let Err(e) = infra::file_list::batch_process(events).await {
                    let deterministic = e.is_deterministic_db_error();
                    log::error!(
                        "[COMPACTOR] batch_process to db failed (attempt \
                         {attempt}/{MAX_ATTEMPTS}{}): {e}",
                        if deterministic {
                            ", deterministic — not retrying"
                        } else {
                            ""
                        },
                    );
                    last_error = Some(e);
                    if deterministic {
                        break;
                    }
                    continue;
                }
                mark_deleted_done = true;
            }
            if !del_items.is_empty()
                && let Err(e) =
                    infra_file_list::batch_add_deleted(org_id, created_at, &del_items).await
            {
                let deterministic = e.is_deterministic_db_error();
                log::error!(
                    "[COMPACTOR] batch_add_deleted to db failed (attempt \
                     {attempt}/{MAX_ATTEMPTS}{}): {e}",
                    if deterministic {
                        ", deterministic — not retrying"
                    } else {
                        ""
                    },
                );
                last_error = Some(e);
                if deterministic {
                    break;
                }
                continue;
            }
            success = true;
            break;
        }
    }

    // handle dump_stats for file_list type streams
    if success && stream_type == StreamType::Filelist && cfg.compact.file_list_dump_enabled {
        let (deleted_files, new_files): (Vec<_>, Vec<_>) = events.iter().partition(|e| e.deleted);
        super::dump::handle_dump_stats_on_merge(&deleted_files, &new_files).await;
    }

    if success {
        // send broadcast to other nodes
        if cfg.cache_latest_files.enabled {
            // get id for all the new files
            let file_ids = infra_file_list::query_ids_by_files(events).await?;
            let mut events = events.to_vec();
            for event in events.iter_mut() {
                if let Some(id) = file_ids.get(&event.key) {
                    event.id = *id;
                }
            }
            if let Err(e) = db::file_list::broadcast::send(&events).await {
                log::error!("[COMPACTOR] send broadcast for file_list failed: {e}");
            }
        }
    } else {
        return Err(anyhow::anyhow!(
            "file_list batch write to db failed: {}",
            last_error.map_or_else(|| "unknown error".to_string(), |e| e.to_string()),
        ));
    }

    Ok(())
}

/// M19: HEAD every input of a failed merge and remove the file_list row —
/// plus the object pair via [`file_list::delete_parquet_file`] (idempotent,
/// per-key not-found tolerated) — of every input whose DATA object no
/// longer exists in the store (deleted externally, e.g. S3 lifecycle
/// expiry). Returns how many rows were removed. Only typed
/// `object_store::Error::NotFound` HEAD failures count; transient HEAD
/// errors leave the row alone (the job retry re-checks).
async fn reconcile_missing_merge_inputs(files: &[FileKey]) -> usize {
    let mut removed = 0;
    for file in files {
        match storage::head(&file.account, &file.key).await {
            Ok(_) => {}
            Err(object_store::Error::NotFound { .. }) => {
                log::warn!(
                    "[COMPACT] merge input {} no longer exists in object store (deleted externally), deleting entry from file_list",
                    file.key,
                );
                if let Err(e) =
                    file_list::delete_parquet_file(&file.account, &file.key, false).await
                {
                    log::error!("[COMPACT] delete from file_list err: {e}");
                } else {
                    removed += 1;
                }
            }
            Err(e) => {
                log::warn!(
                    "[COMPACT] merge input existence check failed for {} (row kept): {e}",
                    file.key,
                );
            }
        }
    }
    removed
}

async fn cache_remote_files(files: &[FileKey]) -> Result<Vec<String>, anyhow::Error> {
    let cfg = get_config();
    // Indexed VIX merges consume the sidecar almost as eagerly as the data
    // footer/docs object.  Prefetch both through the same bounded cache
    // ladder; previously only data objects were warmed and dictionary merge
    // paid many remote range requests for `.vxi`.
    let scan_size = files
        .iter()
        .map(|f| f.meta.compressed_size.saturating_add(f.meta.index_size))
        .sum::<i64>();
    if is_local_disk_storage()
        || !cfg.disk_cache.enabled
        || scan_size >= cfg.disk_cache.skip_size as i64
    {
        return Ok(Vec::new());
    };

    let mut objects = Vec::with_capacity(files.len().saturating_mul(2));
    for file in files {
        objects.push((
            file.account.clone(),
            file.key.clone(),
            file.meta.compressed_size as usize,
            true,
        ));
        if file.meta.index_size > 0
            && let Some(sidecar) = config::vix_sidecar_key(&file.key, file.meta.index_generation)
        {
            objects.push((
                file.account.clone(),
                sidecar,
                file.meta.index_size as usize,
                false,
            ));
        }
    }

    let mut tasks = Vec::with_capacity(objects.len());
    let semaphore = std::sync::Arc::new(Semaphore::new(cfg.limit.cpu_num));
    // H3: the semaphore caps this job's request PARALLELISM; the
    // process-wide byte budget caps in-flight BYTES across all merge jobs
    // (admission by compressed_size; a worker holding nothing always admits
    // one download, so oversize files delay but never starve).
    let download_budget = super::download_budget::global();
    let worker_bytes = std::sync::Arc::new(super::download_budget::WorkerBytes::default());
    for (file_account, file_name, file_size, required_data_object) in objects {
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        let budget = download_budget.clone();
        let worker = worker_bytes.clone();
        let task: tokio::task::JoinHandle<Option<String>> = tokio::task::spawn(async move {
            let ret = if !file_data::disk::exist(&file_name).await {
                // admit the bytes into the global budget only for a real
                // download; released when the download finishes (drop)
                let _admitted = budget.admit(worker, file_size as u64).await;
                file_data::disk::download(&file_account, &file_name, Some(file_size)).await
            } else {
                Ok(0)
            };
            // A missing DATA object invalidates its file-list row. A sidecar
            // miss is deliberately non-destructive here: the merge/heal path
            // owns the capability fallback and will rebuild it, whereas
            // deleting the live data row would lose records.
            let file_name = match ret {
                Ok(data_len) => {
                    if data_len > 0 && data_len != file_size {
                        log::warn!(
                            "[COMPACT] download file {file_name} found size mismatch, expected: {file_size}, actual: {data_len}, will skip it",
                        );
                        let _ = file_data::disk::remove(&file_name).await;
                        required_data_object.then_some(file_name)
                    } else {
                        None
                    }
                }
                Err(e) => {
                    let detail = e.to_string();
                    if required_data_object
                        && (detail.to_lowercase().contains("not found")
                            || detail.to_lowercase().contains("data size is zero"))
                    {
                        // delete file from file list AND the object pair:
                        // file_list_only=false also issues the storage
                        // deletes — the data object is already gone (that is
                        // the 404), but a `.vix` input's `.vxi` index sidecar
                        // may still exist (a heal rewrites it later than the
                        // data object, resetting its lifecycle age), and the
                        // engine owns the pair (M19). storage::del tolerates
                        // per-key not-found.
                        log::error!("[COMPACT] found invalid file: {file_name}, will delete it");
                        if let Err(e) =
                            file_list::delete_parquet_file(&file_account, &file_name, false).await
                        {
                            log::error!("[COMPACT] delete from file_list err: {e}");
                        }
                        Some(file_name)
                    } else {
                        let object_kind = if required_data_object {
                            "data"
                        } else {
                            "index sidecar"
                        };
                        log::warn!(
                            "[COMPACT] prefetch {object_kind} {file_name} to cache failed; merge range reads will retry/fallback: {detail}"
                        );
                        // remove downloaded file
                        let _ = file_data::disk::remove(&file_name).await;
                        None
                    }
                }
            };
            drop(permit);
            file_name
        });
        tasks.push(task);
    }

    let mut delete_files = Vec::new();
    for task in tasks {
        match task.await {
            Ok(file) => {
                if let Some(file) = file {
                    delete_files.push(file);
                }
            }
            Err(e) => {
                log::error!("[COMPACTOR] load file task err: {e}");
            }
        }
    }

    Ok(delete_files)
}

/// sort by time range without overlapping
fn sort_by_time_range(mut file_list: Vec<FileKey>) -> Vec<FileKey> {
    use std::{cmp::Reverse, collections::BinaryHeap};

    let files_num = file_list.len();
    file_list.sort_by_key(|f| f.meta.min_ts);
    let mut groups: Vec<Vec<FileKey>> = Vec::with_capacity(files_num);
    // The former first-fit scan walked every existing group for every file,
    // which turns a heavily overlapping partition into O(files * groups).
    // A min-heap exposes the group whose tail ends first; if that tail still
    // overlaps the next file, every other group overlaps it as well.  Group
    // ids keep the final flattening deterministic without moving the groups.
    let mut available: BinaryHeap<Reverse<(i64, usize)>> = BinaryHeap::new();
    for file in file_list {
        if available
            .peek()
            .is_some_and(|Reverse((max_ts, _))| file.meta.min_ts >= *max_ts)
        {
            let Reverse((_, group_id)) = available
                .pop()
                .expect("peek proved that a time-range group is available");
            let next_max = file.meta.max_ts;
            groups[group_id].push(file);
            available.push(Reverse((next_max, group_id)));
        } else {
            let next_max = file.meta.max_ts;
            let group_id = groups.len();
            groups.push(vec![file]);
            available.push(Reverse((next_max, group_id)));
        }
    }
    let mut files = Vec::with_capacity(files_num);
    for group in groups {
        files.extend(group);
    }
    files
}

#[cfg(test)]
mod tests {
    use std::future::ready;

    use config::meta::stream::{FileKey, FileMeta};

    use super::*;

    // Helper function to create test FileKey
    fn create_file_key(key: &str, min_ts: i64, max_ts: i64, original_size: i64) -> FileKey {
        FileKey {
            id: 0,
            account: "test_account".to_string(),
            key: key.to_string(),
            meta: FileMeta {
                min_ts,
                max_ts,
                records: 100,
                original_size,
                compressed_size: original_size / 2, // assume 50% compression
                index_size: 0,
                flattened: false,
                bloom_ver: 0,
                ..Default::default()
            },
            deleted: false,
            selection: None,
            row_group_size: None,
            selection_exact: false,
            native_predicate: Default::default(),
        }
    }

    fn indexed_trace_batch(batch_id: usize, keys: &[&str], size: i64) -> MergeBatch {
        MergeBatch {
            job_id: 0,
            batch_id,
            org_id: "org".to_string(),
            stream_type: StreamType::Traces,
            stream_name: "default".to_string(),
            prefix: "files/org/traces/default/2026/09/01/00".to_string(),
            files: keys
                .iter()
                .map(|key| {
                    let mut file = create_file_key(key, 1, 2, size);
                    file.meta.index_size = 64;
                    file
                })
                .collect(),
            format_upgrade: false,
            settled: false,
            cancel: MergeCancellation::default(),
        }
    }

    /// Near-expiry skip: the floor is `now - (retention - skip)`; an hour
    /// is skipped only when it ends at or before the floor, so the hour that
    /// straddles the floor still merges. Off when the policy is 0, wider than
    /// the retention, or the stream never expires.
    #[test]
    fn merge_worth_floor_skips_only_hours_fully_below_it() {
        let day = hour_micros(24);
        let now = 1_800_000_000_000_000_i64 + 17 * hour_micros(1) + 900_000_000;
        // retention 30d, skip 7d → floor 23 days before now
        let floor = merge_worth_floor_micros(now, Some(30), 7).expect("policy on");
        assert_eq!(floor, now - 23 * day);
        let floor_hour = floor - floor % hour_micros(1);
        assert!(
            hour_below_merge_worth_floor(floor_hour - hour_micros(1), Some(floor)),
            "the hour ending before the floor is skipped"
        );
        assert!(
            !hour_below_merge_worth_floor(floor_hour, Some(floor)),
            "the hour containing the floor still merges"
        );
        assert!(!hour_below_merge_worth_floor(now - day, Some(floor)));
        assert!(!hour_below_merge_worth_floor(now - 29 * day, None));

        // sweep windows clamp their start to the floor and never move it later
        assert_eq!((now - 30 * day).max(floor), floor);
        assert_eq!((now - 10 * day).max(floor), now - 10 * day);

        // policy off / invalid / infinite retention
        assert_eq!(merge_worth_floor_micros(now, Some(30), 0), None);
        assert_eq!(merge_worth_floor_micros(now, Some(30), 30), None);
        assert_eq!(merge_worth_floor_micros(now, Some(7), 10), None);
        assert_eq!(merge_worth_floor_micros(now, None, 7), None);
    }

    #[tokio::test]
    async fn index_repair_plan_defers_only_incompatible_groups() {
        for stream_type in [StreamType::Logs, StreamType::Traces] {
            let mut legacy =
                indexed_trace_batch(0, &["legacy-a.vix", "legacy-b.vix", "late.vix"], 600);
            let mut compatible = indexed_trace_batch(1, &["current-a.vix", "current-b.vix"], 600);
            legacy.stream_type = stream_type;
            compatible.stream_type = stream_type;
            let mut probed = Vec::new();
            let (planned, replan) = queue_required_index_repairs(
                vec![legacy, compatible.clone()],
                MergeSizeLimits::new(1_000, 0),
                |file: FileKey| {
                    probed.push(file.key.clone());
                    ready(Ok(file
                        .key
                        .starts_with("legacy")
                        .then(|| "missing duration terms".to_string())))
                },
            )
            .await
            .unwrap();
            assert!(replan);
            assert_eq!(probed.len(), 5);
            assert_eq!(planned.len(), 3);
            assert_eq!(planned[0].files[0].key, "legacy-a.vix");
            assert_eq!(planned[1].files[0].key, "legacy-b.vix");
            assert_eq!(planned[0].files.len(), 1);
            assert_eq!(planned[1].files.len(), 1);
            assert_eq!(planned[2].files, compatible.files);
            for (id, batch) in planned.iter().enumerate() {
                assert_eq!(
                    batch.batch_id, id,
                    "repair expansion must preserve result routing"
                );
                assert!(
                    batch.files.iter().all(|file| file.key != "late.vix"),
                    "the dependent merge must wait for a fresh file-list snapshot"
                );
            }
        }
    }

    #[tokio::test]
    async fn index_repair_preflight_respects_rebuild_limits() {
        for (stream_type, index_size, original, compressed, expected_probes) in [
            (StreamType::Traces, 64, 600, 100, 2),
            (StreamType::Traces, 64, 100, 600, 2),
            (StreamType::Traces, 64, 500, 500, 0),
            (StreamType::Logs, 64, 600, 100, 2),
            (StreamType::Logs, 64, 100, 600, 2),
            (StreamType::Logs, 64, 500, 500, 0),
            (StreamType::Logs, 0, 600, 600, 0),
            (StreamType::Metrics, 64, 600, 600, 0),
            (StreamType::Traces, 0, 600, 600, 0),
        ] {
            let mut batch = indexed_trace_batch(0, &["a.vix", "b.vix"], original);
            batch.stream_type = stream_type;
            for file in &mut batch.files {
                file.meta.index_size = index_size;
                file.meta.compressed_size = compressed;
            }
            let mut probes = 0;
            let (planned, replan) = queue_required_index_repairs(
                vec![batch.clone()],
                MergeSizeLimits::new(1_000, 0),
                |_: FileKey| {
                    probes += 1;
                    ready(Ok(None))
                },
            )
            .await
            .unwrap();
            assert_eq!(
                probes, expected_probes,
                "{stream_type}/{index_size}/{original}/{compressed}"
            );
            assert!(
                !replan,
                "compatible groups must proceed without a repair pass"
            );
            assert_eq!(planned.len(), 1);
            assert_eq!(planned[0].files, batch.files);
        }
    }

    #[tokio::test]
    async fn index_repair_probe_error_prevents_dispatch() {
        let result = queue_required_index_repairs(
            vec![indexed_trace_batch(0, &["legacy.vix", "late.vix"], 600)],
            MergeSizeLimits::new(1_000, 0),
            |_: FileKey| ready(Err(anyhow::anyhow!("object store unavailable"))),
        )
        .await;
        let error = match result {
            Err(error) => format!("{error:#}"),
            Ok(_) => panic!("required preflight failure must fail the pass"),
        };
        assert!(error.contains("legacy.vix"), "{error}");
        assert!(error.contains("object store unavailable"), "{error}");
    }

    #[tokio::test]
    async fn index_repair_preflight_reconciles_only_missing_data() {
        use crate::compact::jobs_test_support::{retry_busy, setup};
        let _guard = setup().await;
        std::fs::create_dir_all(&get_config().common.data_stream_dir).unwrap();
        let org = format!("repairmissing{}", config::utils::time::now_micros());
        let gone = format!("files/{org}/traces/default/2026/09/01/00/gone.vix");
        let present = format!("files/{org}/traces/default/2026/09/01/00/present.vix");
        storage::put("", &present, Bytes::from_static(b"still-here"))
            .await
            .unwrap();
        let mut batch = indexed_trace_batch(0, &[&gone, &present], 600);
        for file in &mut batch.files {
            file.account.clear();
            file.meta.compressed_size = 4_096;
        }
        retry_busy("seed repair inputs", || {
            infra_file_list::batch_add(&batch.files)
        })
        .await;
        let schema = Arc::new(Schema::empty());
        let cancel = MergeCancellation::default();
        let result = queue_required_index_repairs(
            vec![batch.clone()],
            MergeSizeLimits::new(1_000, 0),
            |file: FileKey| {
                let schema = Arc::clone(&schema);
                let cancel = cancel.clone();
                async move {
                    match single_core_file_heal_status(
                        StreamType::Traces,
                        &file,
                        schema,
                        vec![],
                        vec![],
                        false,
                        &cancel,
                    )
                    .await?
                    {
                        crate::service::vix::core_writer::CoreFileStatus::NeedsRebuild(r) => {
                            Ok(Some(r))
                        }
                        crate::service::vix::core_writer::CoreFileStatus::Current
                        | crate::service::vix::core_writer::CoreFileStatus::NeedsFormatUpgrade(_) => {
                            Ok(None)
                        }
                    }
                }
            },
        )
        .await;
        match result {
            Err(error) => assert!(storage::is_not_found_error(&error), "{error:#}"),
            Ok(_) => panic!("the missing input must requeue the job with a fresh snapshot"),
        }
        assert!(
            !infra_file_list::contains(&gone).await.unwrap(),
            "the stale row must not wedge every retry"
        );
        assert!(infra_file_list::contains(&present).await.unwrap());

        // A sidecar 404 or a misleading error string must never delete a
        // live data file: only the independent DATA HEAD can authorize it.
        batch.files.swap(0, 1);
        assert!(
            queue_required_index_repairs(
                vec![batch],
                MergeSizeLimits::new(1_000, 0),
                |_: FileKey| { ready(Err(anyhow::anyhow!("index sidecar not found"))) }
            )
            .await
            .is_err()
        );
        assert!(infra_file_list::contains(&present).await.unwrap());
        assert_eq!(
            storage::get_bytes("", &present).await.unwrap().as_ref(),
            b"still-here"
        );
        retry_busy("cleanup repair input", || {
            file_list::delete_parquet_file("", &present, false)
        })
        .await;
    }

    #[tokio::test]
    async fn index_repair_pass_requeues_until_fresh_generation_can_merge() {
        use crate::compact::jobs_test_support::{retry_busy, setup};
        let _guard = setup().await;
        for stream_type in [StreamType::Logs, StreamType::Traces] {
            let offset = config::utils::time::now_micros();
            let org = format!("indexrepair{offset}");
            let node = "index-repair-test";
            let id = retry_busy("add repair job", || {
                infra_file_list::add_job(&org, stream_type, "default", offset)
            })
            .await;
            let claim = async || {
                retry_busy("claim repair job", || {
                    infra_file_list::get_pending_jobs(
                        node,
                        1,
                        FileListJobOrder::EnqueueOldest,
                        Some(offset),
                        Some(offset + 1),
                    )
                })
                .await
            };
            let first = claim().await.remove(0);
            assert_eq!(first.id, id);
            let mut batch = indexed_trace_batch(0, &["legacy.vix", "late.vix"], 600);
            batch.stream_type = stream_type;
            let probe = |file: FileKey| {
                ready(Ok((file.key == "legacy.vix"
                    && file.meta.index_generation == 0)
                    .then(|| "missing duration terms".to_string())))
            };
            let (repairs, replan) = queue_required_index_repairs(
                vec![batch.clone()],
                MergeSizeLimits::new(1_000, 0),
                probe,
            )
            .await
            .unwrap();
            assert_eq!(repairs.len(), 1);
            assert_eq!(repairs[0].files.len(), 1);
            // Both successful in-place publication and a sidecar CAS loser
            // return empty events. Neither completes the dependent merge.
            assert!(build_commit_events(Vec::new(), &[]).is_empty());
            complete_merge_pass(
                id,
                node,
                first.lease_generation,
                replan,
                &MergeCancellation::default(),
            )
            .await
            .unwrap();
            let second = claim().await.remove(0);
            assert_eq!(second.id, id);
            assert!(second.lease_generation > first.lease_generation);
            for stale_replan in [true, false] {
                let stale = MergeCancellation::default();
                assert!(
                    complete_merge_pass(id, node, first.lease_generation, stale_replan, &stale)
                        .await
                        .is_err()
                );
                assert!(stale.is_cancelled());
            }
            let cancelled = MergeCancellation::default();
            cancelled.cancel();
            assert!(
                complete_merge_pass(id, node, second.lease_generation, true, &cancelled)
                    .await
                    .is_err()
            );
            assert!(
                infra_file_list::touch_job_lease(
                    id,
                    node,
                    second.lease_generation,
                    FileListJobStatus::Running
                )
                .await
                .unwrap(),
                "stale/cancelled completions must leave the successor running"
            );

            let mut refreshed = batch;
            refreshed.files[0].meta.index_generation = 1;
            let (merges, replan) = queue_required_index_repairs(
                vec![refreshed],
                MergeSizeLimits::new(1_000, 0),
                probe,
            )
            .await
            .unwrap();
            assert!(!replan);
            assert_eq!(merges[0].files.len(), 2);
            assert_eq!(merges[0].files[0].meta.index_generation, 1);
            complete_merge_pass(
                id,
                node,
                second.lease_generation,
                replan,
                &MergeCancellation::default(),
            )
            .await
            .unwrap();
            assert!(
                claim().await.is_empty(),
                "the completed merge must not be requeued"
            );
            assert!(
                !infra_file_list::touch_job_lease(
                    id,
                    node,
                    second.lease_generation,
                    FileListJobStatus::Running
                )
                .await
                .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn index_repair_probe_stops_before_io_when_cancelled() {
        let cancel = MergeCancellation::default();
        cancel.cancel();
        let error = single_core_file_heal_status(
            StreamType::Traces,
            &create_file_key("missing.vix", 1, 2, 1),
            Arc::new(Schema::empty()),
            vec![],
            vec![],
            false,
            &cancel,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("cancelled"), "{error:#}");
    }

    #[test]
    fn compact_should_upgrade_v4_policy_matrix() {
        let mut compact = config::config::Compact::default();
        // Default off: both since == 0 and empty streams deny upgrades.
        assert!(!compact.should_upgrade_v4("default", "logs", "apisix", 1_000_000));

        compact.upgrade_v4_since = 500_000;
        // Still off when stream allowlist is empty.
        assert!(!compact.should_upgrade_v4("default", "logs", "apisix", 1_000_000));

        compact.upgrade_v4_streams =
            " default/logs/apisix , aws_vpc_flow_logs , default/traces/default ".to_string();
        // Timestamp boundary: strictly below since is rejected, >= since is allowed.
        assert!(!compact.should_upgrade_v4("default", "logs", "apisix", 499_999));
        assert!(compact.should_upgrade_v4("default", "logs", "apisix", 500_000));
        // Full triple match checks org, stream_type, and stream_name.
        assert!(!compact.should_upgrade_v4("other", "logs", "apisix", 1_000_000));
        assert!(!compact.should_upgrade_v4("default", "traces", "apisix", 1_000_000));
        assert!(compact.should_upgrade_v4("default", "traces", "default", 1_000_000));
        assert!(!compact.should_upgrade_v4("default", "logs", "default", 1_000_000));
        // Bare stream name matches across org/type.
        assert!(compact.should_upgrade_v4("default", "logs", "aws_vpc_flow_logs", 1_000_000));
        assert!(!compact.should_upgrade_v4("default", "logs", "k8s_cluster_logs", 1_000_000));

        // Wildcard matches every stream at or after since.
        compact.upgrade_v4_streams = "*".to_string();
        assert!(compact.should_upgrade_v4("any", "logs", "k8s_cluster_logs", 500_000));
        assert!(!compact.should_upgrade_v4("any", "logs", "k8s_cluster_logs", 499_999));
    }

    #[tokio::test]
    async fn merge_batch_result_wait_stops_on_cancellation() {
        let (_tx, mut rx) = mpsc::channel::<MergeBatchOutcome>(1);
        let cancel = MergeCancellation::default();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
            trigger.cancel();
        });

        let outcome = tokio::time::timeout(
            tokio::time::Duration::from_secs(1),
            receive_merge_batch_result(&mut rx, &cancel),
        )
        .await
        .expect("cancelled result wait must not deadlock");
        assert!(matches!(outcome, MergeBatchReceive::Cancelled));
    }

    #[tokio::test]
    async fn merge_batch_submission_stops_on_cancellation() {
        let cancel = MergeCancellation::default();
        let make_batch = |batch_id, cancel: MergeCancellation| MergeBatch {
            job_id: 0,
            batch_id,
            org_id: "org".to_string(),
            stream_type: StreamType::Logs,
            stream_name: "stream".to_string(),
            prefix: "files/org/logs/stream/2026/01/01/00/".to_string(),
            files: Vec::new(),
            format_upgrade: false,
            settled: false,
            cancel,
        };
        let (result_tx, _result_rx) = mpsc::channel::<MergeBatchOutcome>(1);
        let (worker_tx, mut worker_rx) = mpsc::channel::<(MergeSender, MergeBatch)>(1);
        worker_tx
            .send((result_tx.clone(), make_batch(1, cancel.clone())))
            .await
            .expect("fill worker queue");

        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
            trigger.cancel();
        });
        let error = tokio::time::timeout(
            tokio::time::Duration::from_secs(1),
            send_merge_batch(
                &worker_tx,
                result_tx,
                make_batch(2, cancel.clone()),
                &cancel,
            ),
        )
        .await
        .expect("cancelled worker send must not deadlock")
        .expect_err("cancelled worker send must fail");

        assert!(error.to_string().contains("cancelled"));
        let (_, queued) = worker_rx.recv().await.expect("original queued batch");
        assert_eq!(queued.batch_id, 1);
        assert!(
            worker_rx.try_recv().is_err(),
            "cancelled batch must not be queued"
        );
    }

    /// M20b pin: the compactor's parquet merge plans single-partition for
    /// METADATA-class streams ONLY (the prod OOM class was the former
    /// trace_list_index; the remaining Metadata-class stream is
    /// distinct_values_*, which is still size-capped the same way); every
    /// data stream type keeps the multi-partition plan. The plan shape
    /// that `true` buys (target_partitions=1, one SortExec, zero
    /// RepartitionExec) is pinned in
    /// search::datafusion::merge::m13_single_partition_merge_plan_has_no_repartition.
    #[test]
    fn test_m20b_compactor_single_partition_sort_metadata_only() {
        assert!(compact_single_partition_sort(StreamType::Metadata));
        for st in [
            StreamType::Logs,
            StreamType::Traces,
            StreamType::Metrics,
            StreamType::Index,
            StreamType::Filelist,
            StreamType::EnrichmentTables,
            StreamType::ServiceGraph,
        ] {
            assert!(
                !compact_single_partition_sort(st),
                "{st} must keep the multi-partition merge plan"
            );
        }
    }

    /// M29 debt sweep: closed hours holding >= old_data_min_files small
    /// files get a merge job (oldest first), the old-data dead zone included;
    /// hours below the threshold don't; a DONE hour that still holds debt is
    /// resurrected by the next sweep. Sqlite-backed through the real
    /// file_list + job APIs.
    #[tokio::test]
    async fn test_m29_merge_debt_sweep_enqueues_and_resurrects() {
        use crate::compact::jobs_test_support::{retry_busy, setup};
        let _guard = setup().await;
        let cfg = get_config();
        let min_files = cfg.compact.old_data_min_files.max(1) as usize;

        let run = config::utils::time::now_micros();
        let org = format!("m29dorg{run}");
        let stream = format!("m29dstream{run}");
        let node = config::cluster::LOCAL_NODE.uuid.clone();

        // give the stream a compact offset so the sweep sees data without a
        // registered schema (cache-only write, same as the live generators)
        db::compact::files::set_offset(&org, StreamType::Logs, &stream, run, Some(&node))
            .await
            .expect("set compact offset");

        // four seeded cohorts:
        //  - 26h ago: deep backlog, min_files + 2 files -> MUST be enqueued
        //  - 2h ago: inside the old-data lane's default dead zone (old_data_min_hours) -> the debt
        //    sweep MUST cover it anyway
        //  - 5h ago: min_files - 1 INDEX-LESS .vix files -> M31b/.123: the lone-unindexed clause
        //    MUST enqueue it below the floor (these files need the heal visit; pre-.123 this cohort
        //    proved the floor excluded it — that exclusion WAS the convergence wedge)
        //  - 8h ago: min_files - 1 INDEXED .vix files -> the floor still governs indexed files,
        //    MUST NOT enqueue
        let hour = hour_micros(1);
        let now_hour = run - run % hour;
        let dense_old = now_hour - 26 * hour;
        let dense_hot = now_hour - 2 * hour;
        let sparse = now_hour - 5 * hour;
        let sparse_indexed = now_hour - 8 * hour;
        let mk_files = |hour_start: i64, n: usize, index_size: i64| -> Vec<FileKey> {
            let t = Utc.timestamp_nanos(hour_start * 1000);
            (0..n)
                .map(|i| {
                    FileKey::new(
                        0,
                        String::new(),
                        format!(
                            "files/{org}/logs/{stream}/{}/l0_m29_{hour_start}_{i}.vix",
                            t.format("%Y/%m/%d/%H")
                        ),
                        config::meta::stream::FileMeta {
                            min_ts: hour_start + 1,
                            max_ts: hour_start + 10_000_000,
                            records: 100,
                            original_size: 4096,
                            compressed_size: 1024,
                            index_size,
                            ..Default::default()
                        },
                        false,
                    )
                })
                .collect()
        };
        let mut seeded = mk_files(dense_old, min_files + 2, 0);
        seeded.extend(mk_files(dense_hot, min_files + 2, 0));
        if min_files > 1 {
            seeded.extend(mk_files(sparse, min_files - 1, 0));
            seeded.extend(mk_files(sparse_indexed, min_files - 1, 64));
        }
        retry_busy("batch_process seed", || {
            infra_file_list::batch_process(&seeded)
        })
        .await;

        // first sweep: both dense cohorts enqueue, oldest first
        let enqueued = generate_merge_debt_job_by_stream(&org, StreamType::Logs, &stream)
            .await
            .expect("debt sweep");
        assert_eq!(
            enqueued, 3,
            "the two dense cohorts + the below-floor INDEX-LESS cohort carry debt \
             (the indexed below-floor cohort must not)"
        );

        let stream_key = format!("{org}/logs/{stream}");
        let claimed = retry_busy("claim", || {
            infra_file_list::get_pending_jobs(
                "m29-debt-test",
                10_000,
                FileListJobOrder::EnqueueOldest,
                None,
                None,
            )
        })
        .await;
        let mine: Vec<_> = claimed.iter().filter(|j| j.stream == stream_key).collect();
        let offsets: Vec<i64> = mine.iter().map(|j| j.offsets).collect();
        assert_eq!(
            offsets,
            vec![dense_old, sparse, dense_hot],
            "debt hours enqueued oldest cohort first (enqueue-time claim order); the \
             indexed sparse cohort is absent"
        );
        // release strangers claimed alongside ours
        for stranger in claimed.iter().filter(|j| j.stream != stream_key) {
            let id = stranger.id;
            let generation = stranger.lease_generation;
            let released = retry_busy("release stranger", || {
                infra_file_list::set_job_pending_owned(id, "m29-debt-test", generation)
            })
            .await;
            assert!(released, "test must still own stranger claim {id}");
        }

        // a finished hour that still holds debt is resurrected next sweep
        for job in &mine {
            let id = job.id;
            let generation = job.lease_generation;
            let done = retry_busy("set_job_done_owned", || {
                infra_file_list::set_job_done_owned(id, "m29-debt-test", generation)
            })
            .await;
            assert!(done, "test must still own debt claim {id}");
        }
        let enqueued = generate_merge_debt_job_by_stream(&org, StreamType::Logs, &stream)
            .await
            .expect("debt sweep resurrect");
        assert_eq!(enqueued, 3, "done hours with standing debt resurrect");
        let claimed = retry_busy("re-claim", || {
            infra_file_list::get_pending_jobs(
                "m29-debt-test",
                10_000,
                FileListJobOrder::EnqueueOldest,
                None,
                None,
            )
        })
        .await;
        let mine2: Vec<i64> = claimed
            .iter()
            .filter(|j| j.stream == stream_key)
            .map(|j| j.offsets)
            .collect();
        assert_eq!(
            mine2,
            vec![dense_old, sparse, dense_hot],
            "resurrected rows are claimable again"
        );

        // cleanup: our jobs done, strangers restored
        for job in &claimed {
            let id = job.id;
            let generation = job.lease_generation;
            if job.stream == stream_key {
                let done = retry_busy("cleanup done", || {
                    infra_file_list::set_job_done_owned(id, "m29-debt-test", generation)
                })
                .await;
                assert!(done, "test must still own cleanup claim {id}");
            } else {
                let released = retry_busy("cleanup release", || {
                    infra_file_list::set_job_pending_owned(id, "m29-debt-test", generation)
                })
                .await;
                assert!(released, "test must still own cleanup stranger {id}");
            }
        }
    }

    /// M29: the group cutter honors `compact.max_file_count` (the #51 merge
    /// WIDTH cap merge_files enforces), so every dispatched batch is fully
    /// consumable in one pass — the old cutter (bytes + max_group_files=10k
    /// only) built 700-file batches of which merge_files took 128 and left
    /// the tail to be re-planned on the NEXT visit of the hour.
    #[test]
    fn test_m29_group_cutter_honors_max_file_count() {
        let cfg = get_config();
        let width = cfg.compact.max_file_count as usize; // default 128
        assert!(width > 0, "default max_file_count must be a real width cap");
        // 2 * width + 44 non-tiny (5 MiB) files: bytes never bind (default 2GB budget)
        // and standard max_file_count width cap applies.
        let n = 2 * width + 44;
        let file_size = ((cfg.compact.tiny_file_max_mb as i64) + 1) * 1024 * 1024;
        let files: Vec<FileKey> = (0..n)
            .map(|i| create_file_key(&format!("f{i:04}.vix"), 1000 + i as i64, 2000, file_size))
            .collect();

        // settled hour: everything seals, cut at the width
        let mut batches = Vec::new();
        group_files_into_batches(
            &mut batches,
            &files,
            "org",
            StreamType::Logs,
            "s1",
            "files/org/logs/s1/2026/08/24/00",
            MergeSizeLimits::new(cfg.compact.max_file_size as i64, 0),
            true,
            &MergeStrategy::FileTime,
        );
        assert_eq!(batches.len(), 3, "2 full width batches + sealed remainder");
        assert_eq!(batches[0].files.len(), width);
        assert_eq!(batches[1].files.len(), width);
        assert_eq!(batches[2].files.len(), 44);
        let total: usize = batches.iter().map(|b| b.files.len()).sum();
        assert_eq!(
            total, n,
            "a settled hour dispatches every file exactly once"
        );

        // unsettled hour: full-width groups seal; a 44-file remainder is
        // wide enough (>= MIN_PARTIAL_FAN_IN) to seal too
        let mut batches = Vec::new();
        group_files_into_batches(
            &mut batches,
            &files,
            "org",
            StreamType::Logs,
            "s1",
            "files/org/logs/s1/2026/08/24/00",
            MergeSizeLimits::new(cfg.compact.max_file_size as i64, 0),
            false,
            &MergeStrategy::FileTime,
        );
        assert_eq!(batches.len(), 3, "a wide remainder seals even unsettled");

        // unsettled hour with a narrow remainder: it carries to the next round
        let narrow: Vec<FileKey> = files[..2 * width + MIN_PARTIAL_FAN_IN - 1].to_vec();
        let mut batches = Vec::new();
        group_files_into_batches(
            &mut batches,
            &narrow,
            "org",
            StreamType::Logs,
            "s1",
            "files/org/logs/s1/2026/08/24/00",
            MergeSizeLimits::new(cfg.compact.max_file_size as i64, 0),
            false,
            &MergeStrategy::FileTime,
        );
        assert_eq!(
            batches.len(),
            2,
            "unsettled keeps a narrow trailing remainder"
        );
        assert!(batches.iter().all(|b| b.files.len() == width));
    }

    /// Closed-hour FileTime grouping must make constructive progress on the
    /// same <= half-target files that the debt query counts, even when
    /// near-target outputs sit between them in timestamp order.
    #[test]
    fn test_file_time_cutter_pairs_small_debt_across_large_interleavers() {
        let sizes = [900, 252, 900, 127, 900, 195];
        let files: Vec<FileKey> = sizes
            .into_iter()
            .enumerate()
            .map(|(i, size)| {
                create_file_key(
                    &format!("f{i}-{size}.vix"),
                    1_000 + i as i64,
                    2_000 + i as i64,
                    size,
                )
            })
            .collect();

        let mut batches = Vec::new();
        group_files_into_batches(
            &mut batches,
            &files,
            "org",
            StreamType::Logs,
            "s1",
            "files/org/logs/s1/2026/08/24/00",
            MergeSizeLimits::new(1_024, 0),
            true,
            &MergeStrategy::FileTime,
        );
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .files
                .iter()
                .map(|file| file.meta.original_size)
                .collect::<Vec<_>>(),
            vec![252, 127]
        );
        let batched_keys = batches[0]
            .files
            .iter()
            .map(|file| file.key.as_str())
            .collect::<HashSet<_>>();
        assert!(
            files
                .iter()
                .filter(|file| !batched_keys.contains(file.key.as_str()))
                .all(|file| [900, 195].contains(&file.meta.original_size)),
            "large interleavers and the final small singleton must remain live"
        );

        let mut incremental = Vec::new();
        group_files_into_batches(
            &mut incremental,
            &files,
            "org",
            StreamType::Logs,
            "s1",
            "files/org/logs/s1/2026/08/24/00",
            MergeSizeLimits::new(1_024, 0),
            false,
            &MergeStrategy::FileTime,
        );
        assert!(
            incremental.is_empty(),
            "unsettled adjacency and trailing-remainder behavior stays unchanged"
        );
    }

    /// One target for every class: indexed and index-less groups cut at the
    /// same byte ceiling, so a byte is merged toward the final size once.
    #[test]
    fn one_target_groups_indexed_and_index_less_alike() {
        const GIB: i64 = 1024 * 1024 * 1024;
        let target = 8 * GIB;
        let collect = |files: &[FileKey]| {
            let mut batches = Vec::new();
            group_files_into_batches(
                &mut batches,
                files,
                "org",
                StreamType::Logs,
                "default",
                "files/org/logs/default/2026/09/01/00",
                MergeSizeLimits::new(target, 0),
                true,
                &MergeStrategy::FileTime,
            );
            batches
        };
        for indexed in [true, false] {
            let files: Vec<FileKey> = [3 * GIB, 3 * GIB, 2 * GIB, GIB]
                .into_iter()
                .enumerate()
                .map(|(i, size)| {
                    let mut file =
                        create_file_key(&format!("f{i}.vix"), i as i64, i as i64 + 1, size);
                    file.meta.index_size = if indexed { 64 } else { 0 };
                    file
                })
                .collect();
            let batches = collect(&files);
            assert_eq!(batches.len(), 1, "indexed={indexed}");
            assert_eq!(batches[0].files.len(), 3);
            assert_eq!(
                batches[0]
                    .files
                    .iter()
                    .map(|file| file.meta.original_size)
                    .sum::<i64>(),
                8 * GIB
            );
        }
    }

    /// Unsettled hours seal a below-target remainder only once it is
    /// MIN_PARTIAL_FAN_IN wide: two half-target files wait for the sweep-up,
    /// eight tiny stragglers coalesce now.
    #[test]
    fn unsettled_remainder_needs_the_fan_in_floor() {
        let target = 4_096;
        let collect = |files: &[FileKey], settled: bool| {
            let mut batches = Vec::new();
            group_files_into_batches(
                &mut batches,
                files,
                "org",
                StreamType::Traces,
                "default",
                "files/org/traces/default/2026/09/30/03",
                MergeSizeLimits::new(target, 0),
                settled,
                &MergeStrategy::FileTime,
            );
            batches
        };
        let pair: Vec<FileKey> = (0..2)
            .map(|i| create_file_key(&format!("big{i}.vix"), i, i + 1, 1_500))
            .collect();
        assert!(collect(&pair, false).is_empty(), "two 1.5 GB files wait");
        assert_eq!(
            collect(&pair, true).len(),
            1,
            "the settled sweep-up seals them"
        );

        let tiny = |n: i64| -> Vec<FileKey> {
            (0..n)
                .map(|i| create_file_key(&format!("tiny{i}.vix"), i, i + 1, 1))
                .collect()
        };
        assert!(
            collect(&tiny(MIN_PARTIAL_FAN_IN as i64 - 1), false).is_empty(),
            "below the floor the stragglers carry"
        );
        let sealed = collect(&tiny(MIN_PARTIAL_FAN_IN as i64), false);
        assert_eq!(sealed.len(), 1);
        assert_eq!(sealed[0].files.len(), MIN_PARTIAL_FAN_IN);
    }

    fn core_file(name: &str, i: i64, original_size: i64, index_size: i64) -> FileKey {
        let mut file = create_file_key(&format!("{name}.vix"), i, i + 1, original_size);
        file.meta.index_size = index_size;
        file
    }

    fn plan(files: Vec<FileKey>, stream_type: StreamType, age: HourAge) -> PartitionPlan {
        const MIB: i64 = 1024 * 1024;
        plan_partition(
            files,
            "org",
            stream_type,
            "default",
            "files/org/logs/default/2026/09/30/03",
            MergeSizeLimits::new(4096 * MIB, 0),
            age,
            false,
            &MergeStrategy::FileTime,
            false,
        )
    }

    const OPEN: HourAge = HourAge {
        open: true,
        settled: false,
    };
    const UNSETTLED: HourAge = HourAge {
        open: false,
        settled: false,
    };
    const SETTLED: HourAge = HourAge {
        open: false,
        settled: true,
    };

    fn keys(files: &[FileKey]) -> Vec<&str> {
        files.iter().map(|f| f.key.as_str()).collect()
    }

    #[test]
    fn coverage_only_probes_unbatched_indexless_remainders() {
        let files = || {
            vec![
                core_file("plain-a", 0, 10, 0),
                core_file("plain-b", 1, 10, 0),
                core_file("indexed", 2, 10, 10),
            ]
        };
        let coverage_plan = |age, enabled| {
            plan_partition(
                files(),
                "org",
                StreamType::Logs,
                "logs",
                "prefix",
                MergeSizeLimits::new(1000, 0),
                age,
                false,
                &MergeStrategy::FileTime,
                enabled,
            )
        };
        for age in [OPEN, UNSETTLED] {
            let legacy = coverage_plan(age, false);
            assert!(legacy.batch_groups.is_empty());
            assert!(legacy.coverage_candidates.is_empty());
            let covered = coverage_plan(age, true);
            assert!(covered.batch_groups.is_empty());
            assert!(covered.heal_candidates.is_empty());
            assert_eq!(
                keys(&covered.coverage_candidates),
                ["plain-a.vix", "plain-b.vix"]
            );
        }
        let settled = coverage_plan(SETTLED, true);
        assert!(
            settled.coverage_candidates.is_empty(),
            "never schedule a merge input twice"
        );
        assert_eq!(settled.batch_groups.len(), 1);
    }

    /// A file above half the target is final: never grouped, and if it is
    /// index-less it is healed in place from the first round it is seen -
    /// the prod logs L0 (p50 2.7 GB) must not wait for the hour to close nor
    /// be rewritten toward the target with a smaller neighbour.
    #[test]
    fn final_size_index_less_files_heal_instead_of_merging() {
        const MIB: i64 = 1024 * 1024;
        let files = || {
            vec![
                core_file("l0-big", 0, 2_700 * MIB, 0),
                core_file("l0-small", 1, 1_000 * MIB, 0),
            ]
        };
        let open = plan(files(), StreamType::Logs, OPEN);
        assert!(open.batch_groups.is_empty(), "2.7 GB is final, 1 GB waits");
        assert_eq!(
            keys(&open.heal_candidates),
            ["l0-big.vix"],
            "the final L0 heals while the hour is still open"
        );
        for age in [UNSETTLED, SETTLED] {
            let closed = plan(files(), StreamType::Logs, age);
            assert!(closed.batch_groups.is_empty(), "{age:?}: never grouped");
            assert_eq!(
                keys(&closed.heal_candidates),
                ["l0-small.vix", "l0-big.vix"],
                "{age:?}: once closed, the 1 GB file is the lone sub-half core file - probed \
                 in place rather than rewritten with the final one"
            );
        }

        // an already indexed final file is probed only by the sweep-up
        let indexed = |age| {
            plan(
                vec![core_file("done", 0, 3_000 * MIB, 64)],
                StreamType::Logs,
                age,
            )
        };
        assert!(indexed(UNSETTLED).heal_candidates.is_empty());
        assert_eq!(keys(&indexed(SETTLED).heal_candidates), ["done.vix"]);
    }

    /// Sub-half files of one class group toward the single target; the
    /// traces L0 shape (indexed at L0, p50 312 MB) fills one 4 GiB group.
    #[test]
    fn sub_half_files_group_toward_the_single_target() {
        const MIB: i64 = 1024 * 1024;
        let traces: Vec<FileKey> = (0..20)
            .map(|i| core_file(&format!("t{i}"), i, 312 * MIB, MIB))
            .collect();
        let traces_plan = plan(traces, StreamType::Traces, UNSETTLED);
        assert_eq!(
            traces_plan.batch_groups.len(),
            1,
            "13 x 312 MB fill the 4 GiB group; 7 wait"
        );
        assert_eq!(traces_plan.batch_groups[0].files.len(), 13);
        assert!(traces_plan.heal_candidates.is_empty());

        // index-less and indexed core files never share a group
        let mixed: Vec<FileKey> = (0..4)
            .map(|i| core_file(&format!("m{i}"), i, 500 * MIB, i % 2 * MIB))
            .collect();
        let mixed_plan = plan(mixed, StreamType::Logs, SETTLED);
        assert_eq!(mixed_plan.batch_groups.len(), 2);
        for batch in &mixed_plan.batch_groups {
            let indexed: std::collections::HashSet<bool> =
                batch.files.iter().map(|f| f.meta.index_size > 0).collect();
            assert_eq!(indexed.len(), 1, "sidecar-homogeneous groups");
        }
    }

    /// A partition's lone core file is probed once the hour has closed.
    #[test]
    fn lone_core_file_is_probed_after_the_hour_closes() {
        const MIB: i64 = 1024 * 1024;
        let lone = |age| {
            plan(
                vec![core_file("lone", 0, 100 * MIB, 8)],
                StreamType::Logs,
                age,
            )
        };
        assert!(
            lone(OPEN).heal_candidates.is_empty(),
            "more files are coming"
        );
        assert_eq!(keys(&lone(UNSETTLED).heal_candidates), ["lone.vix"]);
        assert_eq!(keys(&lone(SETTLED).heal_candidates), ["lone.vix"]);
    }

    #[test]
    fn indexed_strict_path_covers_log_and_trace_original_and_compressed_caps() {
        for stream_type in [StreamType::Logs, StreamType::Traces] {
            for (original, compressed, expected) in [
                (1_200, 800, true),
                (800, 1_200, true),
                (1_000, 1_000, false),
                (800, 800, false),
            ] {
                assert_eq!(
                    indexed_group_exceeds_global_rebuild_limit(
                        stream_type,
                        true,
                        original,
                        compressed,
                        MergeSizeLimits::new(1_000, 0),
                    ),
                    expected,
                    "{stream_type}/{original}/{compressed}"
                );
                assert!(!indexed_group_exceeds_global_rebuild_limit(
                    stream_type,
                    false,
                    original,
                    compressed,
                    MergeSizeLimits::new(1_000, 0),
                ));
            }
        }
        assert!(!indexed_group_exceeds_global_rebuild_limit(
            StreamType::Metrics,
            true,
            1_200,
            1_200,
            MergeSizeLimits::new(1_000, 0),
        ));
    }

    #[test]
    fn test_sort_by_time_range_edge_case_adjacent_files() {
        let files = vec![
            create_file_key("file1.parquet", 1000, 2000, 1024),
            create_file_key("file2.parquet", 2000, 3000, 1024), // exactly adjacent
            create_file_key("file3.parquet", 3000, 4000, 1024), // exactly adjacent
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 3);

        // Adjacent files should be able to be in the same group
        assert_eq!(result[0].key, "file1.parquet");
        assert_eq!(result[1].key, "file2.parquet");
        assert_eq!(result[2].key, "file3.parquet");
    }

    // Test helper function creation
    #[test]
    fn test_create_file_key_helper() {
        let file_key = create_file_key("test.parquet", 1000, 2000, 1024);
        assert_eq!(file_key.key, "test.parquet");
        assert_eq!(file_key.meta.min_ts, 1000);
        assert_eq!(file_key.meta.max_ts, 2000);
        assert_eq!(file_key.meta.original_size, 1024);
        assert_eq!(file_key.meta.compressed_size, 512); // 50% compression
        assert_eq!(file_key.meta.records, 100);
        assert!(!file_key.meta.flattened);
        assert_eq!(file_key.id, 0);
        assert_eq!(file_key.account, "test_account");
        assert!(!file_key.deleted);
        assert!(file_key.selection.is_none());
    }

    // Boundary tests for sort_by_time_range
    #[test]
    fn test_sort_by_time_range_negative_timestamps() {
        let files = vec![
            create_file_key("file1.parquet", -2000, -1000, 1024),
            create_file_key("file2.parquet", -1000, 0, 1024),
            create_file_key("file3.parquet", 0, 1000, 1024),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].key, "file1.parquet");
        assert_eq!(result[1].key, "file2.parquet");
        assert_eq!(result[2].key, "file3.parquet");
    }

    #[test]
    fn test_sort_by_time_range_large_timestamps() {
        let files = vec![
            create_file_key("file1.parquet", i64::MAX - 2000, i64::MAX - 1000, 1024),
            create_file_key("file2.parquet", i64::MAX - 1000, i64::MAX, 1024),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].key, "file1.parquet");
        assert_eq!(result[1].key, "file2.parquet");
    }

    // Edge case where min_ts equals max_ts (point in time)
    #[test]
    fn test_sort_by_time_range_point_in_time() {
        let files = vec![
            create_file_key("file1.parquet", 1000, 1000, 1024), // Point in time
            create_file_key("file2.parquet", 1000, 2000, 1024), // Overlaps with file1
            create_file_key("file3.parquet", 2000, 2000, 1024), // Point in time, adjacent
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 3);

        // Verify all files are present
        let keys: Vec<&String> = result.iter().map(|f| &f.key).collect();
        assert!(keys.contains(&&"file1.parquet".to_string()));
        assert!(keys.contains(&&"file2.parquet".to_string()));
        assert!(keys.contains(&&"file3.parquet".to_string()));
    }

    #[test]
    fn test_sort_by_time_range_many_files_random_order() {
        let files = vec![
            create_file_key("file_f.parquet", 6000, 7000, 1024),
            create_file_key("file_b.parquet", 2000, 3000, 1024),
            create_file_key("file_d.parquet", 4000, 5000, 1024),
            create_file_key("file_a.parquet", 1000, 2000, 1024),
            create_file_key("file_c.parquet", 3000, 4000, 1024),
            create_file_key("file_e.parquet", 5000, 6000, 1024),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 6);

        // Should be sorted by min_ts (all adjacent files)
        assert_eq!(result[0].key, "file_a.parquet");
        assert_eq!(result[1].key, "file_b.parquet");
        assert_eq!(result[2].key, "file_c.parquet");
        assert_eq!(result[3].key, "file_d.parquet");
        assert_eq!(result[4].key, "file_e.parquet");
        assert_eq!(result[5].key, "file_f.parquet");
    }

    #[test]
    fn test_sort_by_time_range_gaps_between_files() {
        let files = vec![
            create_file_key("file1.parquet", 1000, 2000, 1024),
            create_file_key("file2.parquet", 5000, 6000, 1024), // gap after file1
            create_file_key("file3.parquet", 3000, 4000, 1024), // fits in gap
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 3);

        // Should be sorted by min_ts
        assert_eq!(result[0].key, "file1.parquet");
        assert_eq!(result[1].key, "file3.parquet");
        assert_eq!(result[2].key, "file2.parquet");
    }

    #[test]
    fn test_sort_by_time_range_empty_list() {
        let files = vec![];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 0);
    }

    #[test]
    fn test_sort_by_time_range_single_file() {
        let files = vec![create_file_key("file1.parquet", 1000, 2000, 1024)];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].key, "file1.parquet");
        assert_eq!(result[0].meta.min_ts, 1000);
        assert_eq!(result[0].meta.max_ts, 2000);
    }

    #[test]
    fn test_sort_by_time_range_already_sorted_non_overlapping() {
        let files = vec![
            create_file_key("file1.parquet", 1000, 2000, 1024),
            create_file_key("file2.parquet", 2000, 3000, 1024),
            create_file_key("file3.parquet", 3000, 4000, 1024),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].key, "file1.parquet");
        assert_eq!(result[1].key, "file2.parquet");
        assert_eq!(result[2].key, "file3.parquet");
    }

    #[test]
    fn test_sort_by_time_range_unsorted_non_overlapping() {
        let files = vec![
            create_file_key("file3.parquet", 3000, 4000, 1024),
            create_file_key("file1.parquet", 1000, 2000, 1024),
            create_file_key("file2.parquet", 2000, 3000, 1024),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 3);
        // Should be sorted by min_ts
        assert_eq!(result[0].key, "file1.parquet");
        assert_eq!(result[1].key, "file2.parquet");
        assert_eq!(result[2].key, "file3.parquet");
    }

    #[test]
    fn test_sort_by_time_range_overlapping_files() {
        let files = vec![
            create_file_key("file1.parquet", 1000, 2500, 1024), // overlaps with file2
            create_file_key("file2.parquet", 2000, 3000, 1024), // overlaps with file1
            create_file_key("file3.parquet", 3500, 4000, 1024), // non-overlapping
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 3);

        // First file should be file1 (min_ts = 1000)
        assert_eq!(result[0].key, "file1.parquet");

        // Due to overlapping, file3 should come next (can fit in same group as file1)
        // file2 would be in a separate group since it overlaps with file1
        let mut found_file2 = false;
        let mut found_file3 = false;
        for file in &result {
            if file.key == "file2.parquet" {
                found_file2 = true;
            }
            if file.key == "file3.parquet" {
                found_file3 = true;
            }
        }
        assert!(found_file2);
        assert!(found_file3);
    }

    #[test]
    fn test_sort_by_time_range_complex_overlapping() {
        let files = vec![
            create_file_key("file1.parquet", 1000, 1500, 1024),
            create_file_key("file2.parquet", 1200, 1800, 1024), // overlaps with file1
            create_file_key("file3.parquet", 1600, 2000, 1024), // overlaps with file2
            create_file_key("file4.parquet", 2000, 2500, 1024), // adjacent to file3
            create_file_key("file5.parquet", 3000, 3500, 1024), // separate group
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 5);

        // Verify all files are present
        let keys: Vec<&String> = result.iter().map(|f| &f.key).collect();
        assert!(keys.contains(&&"file1.parquet".to_string()));
        assert!(keys.contains(&&"file2.parquet".to_string()));
        assert!(keys.contains(&&"file3.parquet".to_string()));
        assert!(keys.contains(&&"file4.parquet".to_string()));
        assert!(keys.contains(&&"file5.parquet".to_string()));
    }

    #[test]
    fn test_sort_by_time_range_identical_timestamps() {
        let files = vec![
            create_file_key("file1.parquet", 1000, 2000, 1024),
            create_file_key("file2.parquet", 1000, 2000, 512),
            create_file_key("file3.parquet", 1000, 2000, 2048),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 3);

        // All files have same timestamp, so they should all be in separate groups
        // due to overlap, but ordering should be maintained based on original order after sorting
        let keys: Vec<&String> = result.iter().map(|f| &f.key).collect();
        assert_eq!(keys.len(), 3);
        assert!(keys.contains(&&"file1.parquet".to_string()));
        assert!(keys.contains(&&"file2.parquet".to_string()));
        assert!(keys.contains(&&"file3.parquet".to_string()));
    }

    // ── Additional sort_by_time_range edge-case tests ────────────────────────

    /// Two files share the same min_ts but have different max_ts values.
    /// The file with the smaller max_ts ends first; the second file starts at
    /// the same time and thus overlaps → they must land in different groups.
    #[test]
    fn test_sort_by_time_range_same_min_ts_different_max_ts() {
        let files = vec![
            create_file_key("file_a.parquet", 1000, 3000, 1024),
            create_file_key("file_b.parquet", 1000, 2000, 1024),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 2);
        let keys: Vec<&str> = result.iter().map(|f| f.key.as_str()).collect();
        assert!(keys.contains(&"file_a.parquet"));
        assert!(keys.contains(&"file_b.parquet"));
        // Both share min_ts=1000, so they overlap: each ends up in its own group.
        // Consecutive elements in the output must not have a later file whose
        // min_ts < the predecessor's max_ts within the same group-chain.
        // We just verify the invariant: result preserves all files.
        assert_eq!(result.len(), 2);
    }

    /// All files are completely overlapping (same time range).
    /// Every file goes into a separate group; total count must be preserved.
    #[test]
    fn test_sort_by_time_range_all_identical_ranges() {
        let files = vec![
            create_file_key("file1.parquet", 500, 1500, 1024),
            create_file_key("file2.parquet", 500, 1500, 512),
            create_file_key("file3.parquet", 500, 1500, 2048),
            create_file_key("file4.parquet", 500, 1500, 768),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 4);
        let keys: Vec<&str> = result.iter().map(|f| f.key.as_str()).collect();
        assert!(keys.contains(&"file1.parquet"));
        assert!(keys.contains(&"file2.parquet"));
        assert!(keys.contains(&"file3.parquet"));
        assert!(keys.contains(&"file4.parquet"));
    }

    /// Files whose min_ts == max_ts == 0 (zero timestamps).
    #[test]
    fn test_sort_by_time_range_zero_timestamps() {
        let files = vec![
            create_file_key("file1.parquet", 0, 0, 1024),
            create_file_key("file2.parquet", 0, 1000, 1024),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 2);
        // First file is whichever has min_ts=0; both should survive.
        let keys: Vec<&str> = result.iter().map(|f| f.key.as_str()).collect();
        assert!(keys.contains(&"file1.parquet"));
        assert!(keys.contains(&"file2.parquet"));
    }

    /// Two non-overlapping groups: group A has files [1000,2000] and [2000,3000];
    /// group B has files [1500,2500] and [2500,3500].  The algorithm must
    /// produce exactly 4 files in the output.
    #[test]
    fn test_sort_by_time_range_two_interleaved_groups() {
        // After sort by min_ts:
        //   A1: [1000,2000], B1: [1500,2500], A2: [2000,3000], B2: [2500,3500]
        // A1 opens group-0.  B1 overlaps A1 (1500 < 2000) → opens group-1.
        // A2: min_ts=2000 >= group-0's last max=2000 → fits group-0.
        // B2: min_ts=2500 >= group-1's last max=2500 → fits group-1.
        let files = vec![
            create_file_key("A1.parquet", 1000, 2000, 1024),
            create_file_key("B1.parquet", 1500, 2500, 1024),
            create_file_key("A2.parquet", 2000, 3000, 1024),
            create_file_key("B2.parquet", 2500, 3500, 1024),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 4);
        let keys: Vec<&str> = result.iter().map(|f| f.key.as_str()).collect();
        assert!(keys.contains(&"A1.parquet"));
        assert!(keys.contains(&"A2.parquet"));
        assert!(keys.contains(&"B1.parquet"));
        assert!(keys.contains(&"B2.parquet"));
        // Group-0 chain: A1 then A2 (adjacent).  Verify they appear consecutively.
        let a1_pos = result.iter().position(|f| f.key == "A1.parquet").unwrap();
        let a2_pos = result.iter().position(|f| f.key == "A2.parquet").unwrap();
        assert_eq!(
            a2_pos,
            a1_pos + 1,
            "A1 and A2 should be in the same group (consecutive)"
        );
    }

    /// A chain of files where each one's min_ts equals the previous file's max_ts
    /// (strictly adjacent, no gap).  All should end up in one group.
    #[test]
    fn test_sort_by_time_range_strictly_adjacent_chain() {
        let files = vec![
            create_file_key("f1.parquet", 100, 200, 512),
            create_file_key("f3.parquet", 300, 400, 512),
            create_file_key("f2.parquet", 200, 300, 512),
            create_file_key("f4.parquet", 400, 500, 512),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 4);
        // All are adjacent (min_ts == prev max_ts) so they chain into one group.
        assert_eq!(result[0].key, "f1.parquet");
        assert_eq!(result[1].key, "f2.parquet");
        assert_eq!(result[2].key, "f3.parquet");
        assert_eq!(result[3].key, "f4.parquet");
    }

    /// A single file where min_ts == max_ts (point-in-time, zero-width range).
    #[test]
    fn test_sort_by_time_range_single_point_file() {
        let files = vec![create_file_key("point.parquet", 42, 42, 256)];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].key, "point.parquet");
        assert_eq!(result[0].meta.min_ts, 42);
        assert_eq!(result[0].meta.max_ts, 42);
    }

    // ── sort_by_time_range: additional branch-coverage tests ─────────────────

    /// Two files that don't overlap and have a gap between them.  The second
    /// file's min_ts is strictly greater than the first file's max_ts, so both
    /// land in the same chain (group-0) and appear in order.
    #[test]
    fn test_sort_by_time_range_two_non_overlapping_with_gap() {
        let files = vec![
            create_file_key("early.parquet", 1000, 2000, 512),
            create_file_key("late.parquet", 5000, 6000, 512),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].key, "early.parquet");
        assert_eq!(result[1].key, "late.parquet");
    }

    /// Files presented in strictly descending min_ts order.  After the internal
    /// sort by min_ts the algorithm must produce the same output as if they had
    /// been given in ascending order.
    #[test]
    fn test_sort_by_time_range_descending_input_order() {
        let files = vec![
            create_file_key("f4.parquet", 4000, 5000, 512),
            create_file_key("f3.parquet", 3000, 4000, 512),
            create_file_key("f2.parquet", 2000, 3000, 512),
            create_file_key("f1.parquet", 1000, 2000, 512),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 4);
        // Adjacent chain: all files should appear sorted by min_ts.
        assert_eq!(result[0].key, "f1.parquet");
        assert_eq!(result[1].key, "f2.parquet");
        assert_eq!(result[2].key, "f3.parquet");
        assert_eq!(result[3].key, "f4.parquet");
    }

    /// File where min_ts == max_ts == i64::MIN (boundary value).
    #[test]
    fn test_sort_by_time_range_min_i64_timestamps() {
        let files = vec![
            create_file_key("a.parquet", i64::MIN, i64::MIN, 256),
            create_file_key("b.parquet", i64::MIN, 0, 256),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 2);
        let keys: Vec<&str> = result.iter().map(|f| f.key.as_str()).collect();
        assert!(keys.contains(&"a.parquet"));
        assert!(keys.contains(&"b.parquet"));
    }

    /// A file whose min_ts is greater than its max_ts (malformed / inverted range).
    /// The algorithm must still return all files without panicking.
    #[test]
    fn test_sort_by_time_range_inverted_range_no_panic() {
        let files = vec![
            create_file_key("good.parquet", 1000, 3000, 512),
            create_file_key("bad.parquet", 5000, 2000, 512), // inverted: min > max
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 2);
        let keys: Vec<&str> = result.iter().map(|f| f.key.as_str()).collect();
        assert!(keys.contains(&"good.parquet"));
        assert!(keys.contains(&"bad.parquet"));
    }

    /// Many fully-overlapping files create as many groups as there are files.
    /// Verify that the total count is always preserved regardless of input size.
    #[test]
    fn test_sort_by_time_range_ten_fully_overlapping_files() {
        let files: Vec<FileKey> = (0..10)
            .map(|i| create_file_key(&format!("f{i}.parquet"), 0, 1000, 256))
            .collect();
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 10, "All files must be preserved");
    }

    /// Non-overlapping files interleaved with overlapping ones.
    /// Ensures multiple groups can be built simultaneously and
    /// files correctly land in the first group that can accept them.
    #[test]
    fn test_sort_by_time_range_mixed_overlap_and_gaps() {
        // After sort by min_ts:
        //  A: [100, 200], B: [150, 300], C: [200, 400], D: [300, 500], E: [600, 700]
        // Group-0 starts with A.
        // B (min=150 < A.max=200) → new group-1.
        // C (min=200 >= A.max=200) → fits group-0 (A chain extends to max=400).
        // D (min=300 < C.max=400) in group-0 fails; min=300 >= B.max=300 → fits group-1.
        // E (min=600 >= C.max=400) → fits group-0.
        let files = vec![
            create_file_key("A.parquet", 100, 200, 512),
            create_file_key("B.parquet", 150, 300, 512),
            create_file_key("C.parquet", 200, 400, 512),
            create_file_key("D.parquet", 300, 500, 512),
            create_file_key("E.parquet", 600, 700, 512),
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 5);
        let keys: Vec<&str> = result.iter().map(|f| f.key.as_str()).collect();
        assert!(keys.contains(&"A.parquet"));
        assert!(keys.contains(&"B.parquet"));
        assert!(keys.contains(&"C.parquet"));
        assert!(keys.contains(&"D.parquet"));
        assert!(keys.contains(&"E.parquet"));
    }

    /// Verify `sort_by_time_range` with exactly two files where the second
    /// file's min_ts equals the first file's max_ts — the boundary condition
    /// `min_ts >= max_ts` in the group-fit predicate.
    #[test]
    fn test_sort_by_time_range_exact_boundary_two_files() {
        let files = vec![
            create_file_key("first.parquet", 1000, 2000, 512),
            create_file_key("second.parquet", 2000, 3000, 512), // min == prev max
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 2);
        // min_ts(second) == max_ts(first), so `file.meta.min_ts >= f.meta.max_ts`
        // evaluates to true → second file joins first file's group.
        assert_eq!(result[0].key, "first.parquet");
        assert_eq!(result[1].key, "second.parquet");
    }

    /// A file whose min_ts is one less than the previous group's max_ts must
    /// NOT join that group (it overlaps by 1 microsecond).
    #[test]
    fn test_sort_by_time_range_one_unit_overlap() {
        let files = vec![
            create_file_key("first.parquet", 1000, 2000, 512),
            create_file_key("overlap.parquet", 1999, 3000, 512), // 1999 < 2000
        ];
        let result = sort_by_time_range(files);
        assert_eq!(result.len(), 2);
        // overlap.parquet must be in a different group from first.parquet.
        // The first element should be first.parquet (lower min_ts).
        assert_eq!(result[0].key, "first.parquet");
        // Both files must appear; overlap.parquet goes to a new group.
        let keys: Vec<&str> = result.iter().map(|f| f.key.as_str()).collect();
        assert!(keys.contains(&"overlap.parquet"));
    }

    // ── FIX-B (2026-07-30 audit): deletion-set exactness ─────────────────────

    /// A batch where one file was skipped (size-mismatch download, size
    /// budget cut, ...) must delete ONLY the files that made it into the
    /// merged output; the skipped file gets no delete event.
    #[test]
    fn test_build_commit_events_deletes_only_merged_files() {
        let batch = [
            create_file_key("files/o/logs/s/2026/01/01/00/a.parquet", 1000, 2000, 1024),
            create_file_key("files/o/logs/s/2026/01/01/00/b.parquet", 2000, 3000, 1024),
            create_file_key(
                "files/o/logs/s/2026/01/01/00/skip.parquet",
                3000,
                4000,
                1024,
            ),
        ];
        // merge consumed a + b, skipped skip.parquet
        let merged = &batch[..2];
        let new_file = create_file_key(
            "files/o/logs/s/2026/01/01/00/merged.parquet",
            1000,
            3000,
            2048,
        );
        let events = build_commit_events(vec![new_file.clone()], merged);

        assert_eq!(events.len(), 3, "one add + exactly two deletes");
        let adds = events
            .iter()
            .filter(|e| !e.deleted)
            .map(|e| e.key.as_str())
            .collect::<Vec<_>>();
        assert_eq!(adds, vec![new_file.key.as_str()]);
        let deletes = events
            .iter()
            .filter(|e| e.deleted)
            .map(|e| e.key.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            deletes,
            vec![
                "files/o/logs/s/2026/01/01/00/a.parquet",
                "files/o/logs/s/2026/01/01/00/b.parquet",
            ]
        );
        assert!(
            !events
                .iter()
                .any(|e| e.key == "files/o/logs/s/2026/01/01/00/skip.parquet"),
            "the skipped file must stay live — no event at all"
        );
    }

    /// The <=1-survivor case: `merge_files` returns empty new_files AND an
    /// empty merged set, so the batch releases with NO file_list writes —
    /// no events means `write_file_list` is never reached.
    #[test]
    fn test_build_commit_events_survivor_release_writes_nothing() {
        let events = build_commit_events(Vec::new(), &[]);
        assert!(
            events.is_empty(),
            "a released batch must produce zero file_list events"
        );
    }

    /// Empty-keyed new files are filtered (the all-poison cleanse path
    /// commits inputs-deleted with no output); the deletes must survive.
    #[test]
    fn test_build_commit_events_pure_deletion_keeps_deletes_only() {
        let merged = vec![create_file_key(
            "files/o/logs/s/2026/01/01/00/poison.parquet",
            1000,
            2000,
            1024,
        )];
        let events = build_commit_events(Vec::new(), &merged);
        assert_eq!(events.len(), 1);
        assert!(events[0].deleted);
        assert_eq!(events[0].key, "files/o/logs/s/2026/01/01/00/poison.parquet");
    }

    // ── M19: merge-input reconciliation on externally deleted objects ───────

    /// A failed merge whose inputs include an externally deleted object
    /// (S3 lifecycle expiry) reconciles by HEAD: rows of VANISHED inputs are
    /// removed (pair-delete, idempotent), rows of present inputs stay — so
    /// the job's retry claims only surviving files instead of failing
    /// forever. Sqlite file_list + local-disk object store.
    #[tokio::test]
    async fn m19_reconcile_missing_merge_inputs_removes_only_gone_rows() {
        use crate::compact::jobs_test_support::retry_busy;
        let _guard = crate::compact::jobs_test_support::setup().await;
        std::fs::create_dir_all(&get_config().common.data_stream_dir)
            .expect("create data_stream_dir for tests");

        let run = config::utils::time::now_micros();
        let org = format!("m19recorg{run}");
        let present_key = format!("files/{org}/logs/s1/2021/01/02/00/present.vix");
        let gone_key = format!("files/{org}/logs/s1/2021/01/02/00/gone.vix");
        infra::storage::put("", &present_key, Bytes::from_static(b"still-here"))
            .await
            .expect("put present object");
        // gone_key: row only, no object — the lifecycle-expired shape

        let mk = |key: &str| {
            FileKey::new(
                0,
                String::new(),
                key.to_string(),
                FileMeta {
                    min_ts: 1,
                    max_ts: 2,
                    records: 10,
                    original_size: 100,
                    compressed_size: 10,
                    ..Default::default()
                },
                false,
            )
        };
        let files = vec![mk(&present_key), mk(&gone_key)];
        retry_busy("seed file_list rows", || infra_file_list::batch_add(&files)).await;

        let removed = reconcile_missing_merge_inputs(&files).await;
        assert_eq!(removed, 1, "exactly the vanished input reconciles");
        assert!(
            infra_file_list::contains(&present_key).await.unwrap(),
            "an input whose object exists must keep its row"
        );
        assert!(
            !infra_file_list::contains(&gone_key).await.unwrap(),
            "an input whose object is gone must lose its row"
        );

        // cleanup the surviving row + object
        retry_busy("cleanup surviving row", || {
            file_list::delete_parquet_file("", &present_key, false)
        })
        .await;
    }

    // ── FIX-A (2026-07-30 audit): commit fencing ─────────────────────────────

    fn commit_test_file(org: &str, stream: &str, name: &str) -> FileKey {
        create_file_key(
            &format!("files/{org}/logs/{stream}/2026/01/01/00/{name}.parquet"),
            1_700_000_000_000_000,
            1_700_000_001_000_000,
            1024,
        )
    }

    /// Steal the lease mid-merge => ZERO file_list writes from the loser.
    /// Claim as node-a, commit one fenced batch (lands), let the lease time
    /// out and node-b re-claim, then node-a's late commit must be fully
    /// discarded: no add row, no file_list_deleted row. Sqlite-backed
    /// through the real job API.
    #[tokio::test]
    async fn test_commit_fencing_loser_writes_nothing() {
        use crate::compact::jobs_test_support::retry_busy;
        let _guard = crate::compact::jobs_test_support::setup().await;
        let run = config::utils::time::now_micros();
        let org = format!("fenceorg{run}");
        let stream = format!("fencestream{run}");
        let job_id = retry_busy("add_job", || {
            infra_file_list::add_job(&org, StreamType::Logs, &stream, run)
        })
        .await;

        // claim for node-a (table-wide claim: keep ours, restore strangers)
        let claimed = retry_busy("claim", || {
            infra_file_list::get_pending_jobs(
                "fence-node-a",
                10_000,
                FileListJobOrder::EnqueueOldest,
                None,
                None,
            )
        })
        .await;
        let generation_a = claimed
            .iter()
            .find(|j| j.id == job_id)
            .expect("our job must be claimed")
            .lease_generation;
        for stranger in claimed.iter().filter(|j| j.id != job_id) {
            let id = stranger.id;
            let generation = stranger.lease_generation;
            let released = retry_busy("restore stranger job", || {
                infra_file_list::set_job_pending_owned(id, "fence-node-a", generation)
            })
            .await;
            assert!(released, "node-a must still own stranger claim {id}");
        }

        // the running owner's fenced commit lands: one add + one delete
        let old_a = commit_test_file(&org, &stream, "old_a");
        let new_a = commit_test_file(&org, &stream, "new_a");
        // Generation-fenced retirement requires a live input row, just as
        // a real merge's file-list snapshot does.
        retry_busy("seed owner input", || {
            infra_file_list::batch_add(std::slice::from_ref(&old_a))
        })
        .await;
        let events_a = build_commit_events(vec![new_a.clone()], std::slice::from_ref(&old_a));
        let outcome = retry_busy("owner commit", || {
            commit_batch_if_owner(
                job_id,
                "fence-node-a",
                generation_a,
                &org,
                StreamType::Logs,
                &events_a,
            )
        })
        .await;
        match outcome {
            FencedCommit::Committed => {}
            FencedCommit::LeaseLost => panic!("the running owner must pass the fence"),
        }
        assert!(
            infra::file_list::contains(&new_a.key)
                .await
                .expect("contains"),
            "the owner's add must land"
        );

        // the lease times out; node-b re-claims the re-pended job
        let past_everything = config::utils::time::now_micros() + 1;
        retry_busy("time the lease out", || {
            infra::file_list::check_running_jobs(past_everything)
        })
        .await;
        let reclaimed = retry_busy("re-claim", || {
            infra_file_list::get_pending_jobs(
                "fence-node-b",
                10_000,
                FileListJobOrder::EnqueueOldest,
                None,
                None,
            )
        })
        .await;
        let generation_b = reclaimed
            .iter()
            .find(|j| j.id == job_id)
            .expect("node-b must have re-claimed the job")
            .lease_generation;
        assert_ne!(
            generation_a, generation_b,
            "a stale reset and re-claim must advance the generation"
        );
        for stranger in reclaimed.iter().filter(|j| j.id != job_id) {
            let id = stranger.id;
            let generation = stranger.lease_generation;
            let released = retry_busy("restore stranger job", || {
                infra_file_list::set_job_pending_owned(id, "fence-node-b", generation)
            })
            .await;
            assert!(released, "node-b must still own stranger claim {id}");
        }

        // node-a finishes its merge late: the fenced commit must DISCARD —
        // zero file_list writes from the loser
        let old_b = commit_test_file(&org, &stream, "old_b");
        let new_b = commit_test_file(&org, &stream, "new_b");
        retry_busy("seed successor input", || {
            infra_file_list::batch_add(std::slice::from_ref(&old_b))
        })
        .await;
        let events_b = build_commit_events(vec![new_b.clone()], std::slice::from_ref(&old_b));
        let outcome = retry_busy("loser commit attempt", || {
            commit_batch_if_owner(
                job_id,
                "fence-node-a",
                generation_a,
                &org,
                StreamType::Logs,
                &events_b,
            )
        })
        .await;
        match outcome {
            FencedCommit::LeaseLost => {}
            FencedCommit::Committed => panic!("a stolen lease must not commit"),
        }
        assert!(
            !infra::file_list::contains(&new_b.key)
                .await
                .expect("contains"),
            "the loser's add must NOT land"
        );
        assert!(
            infra_file_list::contains(&old_b.key)
                .await
                .expect("contains"),
            "the loser's input must remain live for the new owner"
        );
        let deleted_rows = infra::file_list::list_deleted()
            .await
            .expect("list_deleted");
        assert!(
            !deleted_rows.iter().any(|d| d.file == old_b.key),
            "the loser's delete must NOT land"
        );

        // the new owner still commits fine
        let outcome = retry_busy("winner commit", || {
            commit_batch_if_owner(
                job_id,
                "fence-node-b",
                generation_b,
                &org,
                StreamType::Logs,
                &events_b,
            )
        })
        .await;
        match outcome {
            FencedCommit::Committed => {}
            FencedCommit::LeaseLost => panic!("the current owner must pass the fence"),
        }
        assert!(
            infra::file_list::contains(&new_b.key)
                .await
                .expect("contains"),
            "the winner's add must land"
        );

        // cleanup
        let done = retry_busy("cleanup set_job_done_owned", || {
            infra_file_list::set_job_done_owned(job_id, "fence-node-b", generation_b)
        })
        .await;
        assert!(done, "node-b must still own the fenced job at cleanup");
    }
}

#[cfg(test)]
mod compressed_target_tests {
    use super::*;

    fn file(id: usize, original: i64, compressed: i64, extension: &str, indexed: bool) -> FileKey {
        FileKey {
            key: format!("f{id}.{extension}"),
            meta: FileMeta {
                min_ts: id as i64,
                max_ts: id as i64 + 1,
                records: 100,
                original_size: original,
                compressed_size: compressed,
                index_size: i64::from(indexed),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn plan(
        files: Vec<FileKey>,
        limits: MergeSizeLimits,
        settled: bool,
        strategy: MergeStrategy,
    ) -> PartitionPlan {
        plan_partition(
            files,
            "org",
            StreamType::Logs,
            "default",
            "prefix",
            limits,
            HourAge {
                open: !settled,
                settled,
            },
            false,
            &strategy,
            true,
        )
    }

    fn widths(plan: &PartitionPlan) -> Vec<usize> {
        plan.batch_groups
            .iter()
            .map(|batch| batch.files.len())
            .collect()
    }

    #[test]
    fn compressed_target_stream_ratios_and_both_caps() {
        // MiB-sized metadata; no payload allocation. The same policy yields
        // different fan-in for high- and low-compression streams.
        for (stream, original, compressed, expected) in [
            ("logs/default", 1500, 100, vec![5, 5, 2]),
            ("logs/apisix", 500, 450, vec![2, 2, 2, 2, 2, 2]),
            ("traces/default", 900, 300, vec![3, 3, 3, 3]),
            ("logs/e2b_prod_logs", 1000, 200, vec![5, 5, 2]),
        ] {
            let limits = MergeSizeLimits::new(8192, 1024);
            for (extension, indexed) in [("vix", true), ("vix", false), ("parquet", false)] {
                for strategy in [
                    MergeStrategy::FileSize,
                    MergeStrategy::FileTime,
                    MergeStrategy::TimeRange,
                ] {
                    let files = (0..12)
                        .map(|id| file(id, original, compressed, extension, indexed))
                        .collect();
                    let plan = plan(files, limits, true, strategy);
                    assert_eq!(widths(&plan), expected, "{stream}/{extension}/{indexed}");
                    for batch in plan.batch_groups {
                        let original = batch.files.iter().map(|file| file.meta.original_size).sum();
                        let compressed = batch
                            .files
                            .iter()
                            .map(|file| file.meta.compressed_size)
                            .sum();
                        assert!(!limits.exceeds_execution(original, compressed));
                    }
                }
            }
        }
    }

    #[test]
    fn compressed_target_final_union_and_late_files() {
        let limits = MergeSizeLimits::new(8192, 1024);
        let mut files = vec![file(0, 4097, 1, "vix", true), file(1, 1, 513, "vix", true)];
        files.extend((2..10).map(|id| file(id, 10, 1, "vix", true)));
        let planned = plan(files, limits, true, MergeStrategy::FileTime);
        assert_eq!(widths(&planned), [8]);
        assert!(
            planned.batch_groups[0]
                .files
                .iter()
                .all(|file| file.meta.min_ts >= 2)
        );
        assert_eq!(planned.heal_candidates.len(), 2);
        let exact = vec![
            file(0, 4096, 512, "vix", true),
            file(1, 4096, 512, "vix", true),
        ];
        assert_eq!(
            widths(&plan(exact, limits, false, MergeStrategy::FileTime)),
            [2]
        );
    }

    #[test]
    fn compressed_target_unsettled_tail_and_class_isolation() {
        let limits = MergeSizeLimits::new(1000, 100);
        for count in [2, 7, 8] {
            let files: Vec<_> = (0..count).map(|id| file(id, 1, 1, "vix", false)).collect();
            let planned = plan(files.clone(), limits, false, MergeStrategy::FileTime);
            assert_eq!(planned.batch_groups.len(), usize::from(count >= 8));
            assert_eq!(
                widths(&plan(files, limits, true, MergeStrategy::FileTime)),
                [count]
            );
        }
        let files = vec![
            file(0, 100, 10, "vix", false),
            file(1, 100, 10, "vix", false),
            file(2, 100, 10, "vix", true),
            file(3, 100, 10, "vix", true),
            file(4, 100, 10, "parquet", false),
            file(5, 100, 10, "parquet", false),
        ];
        let planned = plan(files, limits, true, MergeStrategy::FileTime);
        assert_eq!(widths(&planned), [2, 2, 2]);
        for batch in planned.batch_groups {
            assert_eq!(
                batch.files[0].meta.index_size,
                batch.files[1].meta.index_size
            );
            assert_eq!(
                batch.files[0].key.ends_with("vix"),
                batch.files[1].key.ends_with("vix")
            );
        }
    }

    #[test]
    fn compressed_target_file_size_orders_by_compressed_bytes() {
        let files = vec![
            file(0, 400, 10, "vix", true),
            file(1, 100, 30, "vix", true),
            file(2, 200, 20, "vix", true),
        ];
        let active = plan(
            files.clone(),
            MergeSizeLimits::new(2000, 100),
            true,
            MergeStrategy::FileSize,
        );
        let legacy = plan(
            files,
            MergeSizeLimits::new(2000, 0),
            true,
            MergeStrategy::FileSize,
        );
        let order = |plan: PartitionPlan| {
            plan.batch_groups[0]
                .files
                .iter()
                .map(|file| file.meta.min_ts)
                .collect::<Vec<_>>()
        };
        assert_eq!(order(active), [0, 2, 1]);
        assert_eq!(order(legacy), [1, 2, 0]);
    }

    #[test]
    fn compressed_target_migration_reaches_fixed_point_even_if_output_shrinks() {
        let old = MergeSizeLimits::new(4096, 0);
        let new = MergeSizeLimits::new(8192, 1024);
        let initial: Vec<_> = (0..17).map(|id| file(id, 2500, 160, "vix", true)).collect();
        assert!(
            plan(initial.clone(), old, true, MergeStrategy::FileTime)
                .batch_groups
                .is_empty()
        );
        // Keeping the original cap unchanged deliberately does not re-open old final files.
        assert!(
            plan(
                initial.clone(),
                MergeSizeLimits::new(4096, 1024),
                true,
                MergeStrategy::FileTime
            )
            .batch_groups
            .is_empty()
        );
        for shrink in [1, 2, 16] {
            let mut files = initial.clone();
            let mut merges = 0;
            for round in 0..initial.len() {
                let planned = plan(files.clone(), new, true, MergeStrategy::FileTime);
                if planned.batch_groups.is_empty() {
                    assert!(round > 0);
                    break;
                }
                let before = files.len();
                for (index, batch) in planned.batch_groups.iter().enumerate() {
                    assert!(batch.files.len() >= 2);
                    files.retain(|file| !batch.files.iter().any(|input| input.key == file.key));
                    let original = batch
                        .files
                        .iter()
                        .map(|file| file.meta.original_size)
                        .sum::<i64>()
                        / shrink;
                    let compressed = batch
                        .files
                        .iter()
                        .map(|file| file.meta.compressed_size)
                        .sum::<i64>()
                        / shrink;
                    files.push(file(
                        1000 + round * 100 + index,
                        original,
                        compressed,
                        "vix",
                        true,
                    ));
                    merges += 1;
                }
                assert!(
                    files.len() < before,
                    "each successful ordinary merge retires at least one file"
                );
            }
            assert!(merges < initial.len());
            assert!(
                plan(files.clone(), new, true, MergeStrategy::FileTime)
                    .batch_groups
                    .is_empty()
            );
            // Rolling back cannot split the larger output or rewrite it alone.
            assert!(
                plan(files, old, true, MergeStrategy::FileTime)
                    .batch_groups
                    .len()
                    <= 1
            );
        }
    }

    #[test]
    fn compressed_target_downsampling_preserves_legacy_aggregation_scope() {
        for count in [1, 3, 7] {
            // Compressed sizes deliberately exceed the optional half-target:
            // downsampling must keep exactly the legacy original-size filter.
            let files: Vec<_> = (0..count)
                .map(|id| file(id, 200, 60, "parquet", false))
                .chain(std::iter::once(file(count, 501, 1, "parquet", false)))
                .collect();
            for compressed in [0, 100] {
                let planned = plan_partition(
                    files.clone(),
                    "org",
                    StreamType::Metrics,
                    "m",
                    "prefix",
                    MergeSizeLimits::new(1000, compressed),
                    HourAge {
                        open: false,
                        settled: true,
                    },
                    true,
                    &MergeStrategy::FileTime,
                    false,
                );
                assert_eq!(widths(&planned), [count]);
                assert!(
                    planned.batch_groups[0]
                        .files
                        .iter()
                        .all(|file| { file.meta.original_size == 200 })
                );
            }
        }
    }

    #[test]
    fn compressed_target_mixed_fleet_cannot_cycle_ordinary_merges() {
        let policies = [
            MergeSizeLimits::new(4096, 0),
            MergeSizeLimits::new(16384, 1024),
            MergeSizeLimits::new(8192, 512),
        ];
        for shrink in [1, 2, 16] {
            let mut files: Vec<_> = (0..33).map(|id| file(id, 2500, 160, "vix", true)).collect();
            let initial = files.len();
            let mut merges = 0;
            for round in 0..initial {
                let before_round = files.len();
                for limits in policies {
                    let planned = plan(files.clone(), limits, true, MergeStrategy::FileTime);
                    for batch in planned.batch_groups {
                        assert!(batch.files.len() >= 2);
                        let before = files.len();
                        let original = batch
                            .files
                            .iter()
                            .map(|f| f.meta.original_size)
                            .sum::<i64>()
                            / shrink;
                        let compressed = batch
                            .files
                            .iter()
                            .map(|f| f.meta.compressed_size)
                            .sum::<i64>()
                            / shrink;
                        files.retain(|f| !batch.files.iter().any(|input| input.key == f.key));
                        merges += 1;
                        files.push(file(1000 + merges, original, compressed, "vix", true));
                        assert!(files.len() < before);
                    }
                }
                if files.len() == before_round {
                    break;
                }
                assert!(round + 1 < initial);
            }
            assert!(merges > 0 && merges < initial);
            for limits in policies {
                assert!(
                    plan(files.clone(), limits, true, MergeStrategy::FileTime)
                        .batch_groups
                        .is_empty()
                );
            }
        }
    }

    #[test]
    fn test_m31b_should_defer_index_policy_matrix() {
        let limits = MergeSizeLimits::new(8 * 1024 * 1024 * 1024, 0); // 8 GiB target, 4 GiB half
        let defer_cap = 512 * 1024 * 1024; // 512 MiB ceiling
        let small_hop = 256 * 1024 * 1024;
        let mid_file = 1024 * 1024 * 1024; // 1 GiB: below 4 GiB half-target, above 512 MiB cap
        let sub_half = 512 * 1024 * 1024;
        let above_half = 5 * 1024 * 1024 * 1024;

        // Unsettled multi-file all-index-off at or below 512 MiB -> defer index.
        assert!(should_defer_index_on_core_merge(
            false, false, 8, true, small_hop, small_hop / 5, limits, defer_cap
        ));
        assert!(should_defer_index_on_core_merge(
            false, false, 8, true, sub_half, sub_half / 5, limits, defer_cap
        ));
        // Above 512 MiB cap (even if below 4 GiB half-target) -> index now so recent queries stay fast.
        assert!(!should_defer_index_on_core_merge(
            false, false, 8, true, mid_file, mid_file / 5, limits, defer_cap
        ));
        // Disabled via config -> never defer.
        assert!(!should_defer_index_on_core_merge(
            false, false, 8, true, small_hop, small_hop / 5, limits, 0
        ));
        // Settled hour -> must build final index.
        assert!(!should_defer_index_on_core_merge(
            true, false, 8, true, small_hop, small_hop / 5, limits, defer_cap
        ));
        // Single-file heal -> must build index.
        assert!(!should_defer_index_on_core_merge(
            false, true, 1, true, small_hop, small_hop / 5, limits, defer_cap
        ));
        // Indexed inputs -> never strip existing index.
        assert!(!should_defer_index_on_core_merge(
            false, false, 8, false, small_hop, small_hop / 5, limits, defer_cap
        ));
        // Crossing half-target (final output) -> build index once right now.
        assert!(!should_defer_index_on_core_merge(
            false, false, 8, true, above_half, above_half / 5, limits, defer_cap
        ));
    }

    #[test]
    fn test_m31c_tiny_index_off_files_widen_merge_width() {
        let cfg = get_config();
        let base_width = cfg.compact.max_file_count as usize; // 128
        let tiny_width = cfg.compact.tiny_max_file_count as usize; // 512
        assert!(tiny_width > base_width);
        let make_key = |key: &str, min_ts: i64, max_ts: i64, original_size: i64, index_size: i64| {
            FileKey::new(
                0,
                "test_account".to_string(),
                key.to_string(),
                FileMeta {
                    min_ts,
                    max_ts,
                    records: 100,
                    original_size,
                    compressed_size: original_size / 2,
                    index_size,
                    ..Default::default()
                },
                false,
            )
        };

        // 300 tiny (100 KiB) index-off .vix files collapse into ONE batch instead of 3.
        let tiny_files: Vec<FileKey> = (0..300)
            .map(|i| make_key(&format!("t{i:04}.vix"), 1000 + i as i64, 2000, 100 * 1024, 0))
            .collect();
        let mut batches = Vec::new();
        group_files_into_batches(
            &mut batches,
            &tiny_files,
            "org",
            StreamType::Logs,
            "small_stream",
            "files/org/logs/small_stream/2026/08/24/00",
            MergeSizeLimits::new(cfg.compact.max_file_size as i64, 0),
            true,
            &MergeStrategy::FileTime,
        );
        assert_eq!(batches.len(), 1, "300 tiny index-off files must merge in 1 hop");
        assert_eq!(batches[0].files.len(), 300);

        // Indexed tiny files MUST stay capped at standard max_file_count (128).
        let indexed_tiny: Vec<FileKey> = (0..300)
            .map(|i| make_key(&format!("ix{i:04}.vix"), 1000 + i as i64, 2000, 100 * 1024, 4096))
            .collect();
        let mut indexed_batches = Vec::new();
        group_files_into_batches(
            &mut indexed_batches,
            &indexed_tiny,
            "org",
            StreamType::Logs,
            "indexed_stream",
            "files/org/logs/indexed_stream/2026/08/24/00",
            MergeSizeLimits::new(cfg.compact.max_file_size as i64, 0),
            true,
            &MergeStrategy::FileTime,
        );
        assert_eq!(indexed_batches.len(), 3);
        assert_eq!(indexed_batches[0].files.len(), base_width);
    }
}
