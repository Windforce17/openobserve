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

use config::{cluster::LOCAL_NODE, deverbatim, get_config, spawn_pausable_job};
use tokio::time;

use crate::service::{compact::stats::update_stats_from_file_list, db};

pub async fn run() -> Result<(), anyhow::Error> {
    tokio::task::spawn(update_node_memory_usage());
    tokio::task::spawn(update_node_disk_usage());

    if file_list_update_stats().is_none() {
        log::debug!("[STATS] job not started as not a compactor");
    }

    if cache_stream_stats().await.is_none() {
        log::debug!("[STATS] job not started as not a compactor");
    }

    Ok(())
}

// get stats from file_list to update stream_stats
fn file_list_update_stats() -> Option<tokio::task::JoinHandle<()>> {
    if !LOCAL_NODE.is_compactor() {
        return None;
    }

    // should run it at least every 10 seconds
    Some(spawn_pausable_job!(
        "file_list_update_stats",
        std::cmp::max(10, get_config().limit.calculate_stats_interval),
        {
            match update_stats_from_file_list().await {
                Err(e) => {
                    log::error!("[STATS] run update stream stats from file list error: {e}");
                }
                Ok(_) => {
                    log::debug!("[STATS] run update stream stats success");
                }
            }
        }
    ))
}

// For enterprise with super cluster enabled, we need to wait one round before starting this job
// For OSS version, we will cache the stats first
async fn cache_stream_stats() -> Option<tokio::task::JoinHandle<()>> {
    if !LOCAL_NODE.is_ingester()
        && !LOCAL_NODE.is_querier()
        && !LOCAL_NODE.is_compactor()
        && !LOCAL_NODE.is_alert_manager()
    {
        return None;
    }

    // should run it at least every minute
    #[cfg(feature = "enterprise")]
    let need_wait_one_around = o2_enterprise::enterprise::common::config::get_config()
        .super_cluster
        .enabled;
    #[cfg(not(feature = "enterprise"))]
    let need_wait_one_around = false;

    // wait one around to make sure the dependent models are ready
    if need_wait_one_around {
        tokio::time::sleep(time::Duration::from_secs(std::cmp::max(
            60,
            get_config().limit.calculate_stats_interval,
        )))
        .await;
    }

    Some(spawn_pausable_job!(
        "cache_stream_stats",
        std::cmp::max(60, get_config().limit.calculate_stats_interval),
        {
            if let Err(e) = db::file_list::cache_stats().await {
                log::error!("[STATS] run cached stream stats error: {e}");
            } else {
                log::debug!("[STATS] run cached stream stats success");
            }
        },
        sleep_after
    ))
}

// update node memory usage metrics every second
async fn update_node_memory_usage() -> Result<(), anyhow::Error> {
    if let Some(ledger) = config::memory_ledger::global() {
        return update_observed_memory(ledger).await;
    }
    // Off retains the original sampler, metric publication and sleep cadence.
    let mut pressure = heap_profile_pressure_trigger();
    let is_querier = LOCAL_NODE.is_querier();
    loop {
        let mem_usage = config::utils::sysinfo::get_memory_usage();
        config::metrics::NODE_MEMORY_USAGE
            .with_label_values::<&str>(&[])
            .set(mem_usage as i64);
        if let Some(trigger) = pressure.as_mut() {
            trigger.sample(mem_usage);
        }
        let cgroup = config::utils::sysinfo::cgroup_memory::read();
        publish_cgroup_memory(cgroup.as_ref());
        if is_querier {
            publish_unaccounted_memory(cgroup.as_ref(), mem_usage, file_stat_cache_bytes());
        }
        tokio::time::sleep(time::Duration::from_secs(1)).await;
    }
}

/// The heap profiler's pressure trigger for this node, fed with the process
/// memory this job already reads once per second for `NODE_MEMORY_USAGE`.
/// Follower admission compares that value with the low watermark; the circuit
/// breaker compares it, plus the bytes its ingest admission has reserved,
/// with the second threshold. `None` unless the heap profiler is active.
fn heap_profile_pressure_trigger() -> Option<config::heap_profile::PressureTrigger> {
    let cfg = get_config();
    let ratio = cfg.common.memory_circuit_breaker_ratio;
    config::heap_profile::pressure_trigger(
        config::search_admission::low_watermark(cfg.limit.mem_total, ratio),
        ingester::admission::envelope_from(cfg.limit.mem_total, ratio),
    )
}

/// Bytes the file statistics cache holds; `None` until its first use.
fn file_stat_cache_bytes() -> Option<u64> {
    std::sync::LazyLock::get(
        &openobserve_core::search::datafusion::storage::file_statistics_cache::GLOBAL_CACHE,
    )
    .map(|cache| cache.memory_size() as u64)
}

/// Export the memory no tracked budget holds, from the cgroup sample and the
/// process memory already read on this tick. A failed process read is `0`
/// and is exported as absent, not as zero usage.
fn publish_unaccounted_memory(
    cgroup: Option<&config::utils::sysinfo::cgroup_memory::MemoryUsage>,
    process_memory: usize,
    file_stat: Option<u64>,
) {
    let anon = cgroup.and_then(|usage| {
        usage
            .stat
            .iter()
            .find(|(key, _)| *key == "anon")
            .map(|(_, bytes)| *bytes)
    });
    config::memory_budget::publish_unaccounted(
        anon,
        (process_memory > 0).then_some(process_memory as u64),
        file_stat,
    );
}

fn publish_cgroup_memory(cgroup: Option<&config::utils::sysinfo::cgroup_memory::MemoryUsage>) {
    let stat_value = |key: &str| {
        cgroup
            .as_ref()
            .and_then(|v| v.stat.iter().find(|(k, _)| *k == key).map(|(_, b)| *b))
    };
    let base = [
        ("current", cgroup.as_ref().map(|v| v.current)),
        ("working_set", cgroup.as_ref().and_then(|v| v.working_set)),
    ];
    let stat = config::utils::sysinfo::cgroup_memory::STAT_KEYS
        .iter()
        .map(|&key| (key, stat_value(key)));
    for (kind, bytes) in base.into_iter().chain(stat) {
        if let Some(bytes) = bytes {
            config::metrics::NODE_CGROUP_MEMORY_BYTES
                .with_label_values(&[kind])
                .set(bytes.min(i64::MAX as u64) as i64);
        } else {
            // Do not expose a stale sample or claim that unreadable means zero.
            let _ = config::metrics::NODE_CGROUP_MEMORY_BYTES.remove_label_values(&[kind]);
        }
    }
    for &event in config::utils::sysinfo::cgroup_memory::EVENT_KEYS.iter() {
        let count = cgroup
            .as_ref()
            .and_then(|v| v.events.iter().find(|(k, _)| *k == event).map(|(_, n)| *n));
        if let Some(count) = count {
            config::metrics::NODE_CGROUP_MEMORY_EVENTS
                .with_label_values(&[event])
                .set(count.min(i64::MAX as u64) as i64);
        } else {
            let _ = config::metrics::NODE_CGROUP_MEMORY_EVENTS.remove_label_values(&[event]);
        }
    }
}

/// One task owns all cgroup reads. Export ticks never perform a second read.
async fn update_observed_memory(
    ledger: &config::memory_ledger::NodeMemoryLedger,
) -> Result<(), anyhow::Error> {
    let Some(period) = memory_ledger_sample_period(&ledger.config) else {
        return Ok(());
    };
    let mut sampling = time::interval(period);
    let mut exporting = time::interval(time::Duration::from_secs(1));
    sampling.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    exporting.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut last = None;
    let mut pressure = heap_profile_pressure_trigger();
    let is_querier = LOCAL_NODE.is_querier();
    loop {
        tokio::select! {
            _ = sampling.tick() => {
                let sample = config::utils::sysinfo::cgroup_memory::read_observed();
                ledger.update_sample(&sample);
                last = Some(sample);
            }
            _ = exporting.tick() => {
                let mem_usage = config::utils::sysinfo::get_memory_usage();
                config::metrics::NODE_MEMORY_USAGE
                    .with_label_values::<&str>(&[])
                    .set(mem_usage as i64);
                if let Some(trigger) = pressure.as_mut() {
                    trigger.sample(mem_usage);
                }
                let cgroup = last.as_ref().and_then(|sample| sample.usage.as_ref());
                publish_cgroup_memory(cgroup);
                let metrics = &config::memory_ledger::metrics::METRICS;
                metrics.publish(ledger, std::time::Instant::now());
                metrics.publish_legacy();
                let file_stat = file_stat_cache_bytes();
                metrics.publish_file_stat(file_stat);
                if is_querier {
                    publish_unaccounted_memory(cgroup, mem_usage, file_stat);
                }
            }
        }
    }
}

fn memory_ledger_sample_period(cfg: &config::QueryMemoryLedgerConfig) -> Option<time::Duration> {
    (cfg.mode == config::QueryMemoryLedgerMode::Observe)
        .then(|| time::Duration::from_millis(cfg.sample_interval_ms))
}

// update node disk usage metrics every 60 seconds
async fn update_node_disk_usage() -> Result<(), anyhow::Error> {
    let cfg = get_config();
    let data_dir_raw = std::path::Path::new(&cfg.common.data_dir)
        .canonicalize()
        .unwrap_or_else(|_| std::path::PathBuf::from(&cfg.common.data_dir));
    // Strip any Windows extended-length prefix (\\?\) returned by canonicalize
    // so comparisons with sysinfo mount points (plain DOS form) work correctly.
    let data_dir_norm = deverbatim(&data_dir_raw).into_owned();

    loop {
        let disks = config::utils::sysinfo::disk::get_disk_usage();
        // Sum up all disks whose mount point is a prefix of the data directory.
        // This finds the disk(s) that actually host the data directory.
        let mut total_space = 0_u64;
        let mut total_used = 0_u64;

        for disk in disks {
            if data_dir_norm.starts_with(disk.mount_point.as_str()) {
                total_space += disk.total_space;
                total_used += disk.total_space - disk.available_space;
            }
        }

        // Only update metrics if we found at least one matching disk
        if total_space > 0 {
            config::metrics::NODE_DISK_TOTAL
                .with_label_values::<&str>(&[])
                .set(total_space as i64);
            config::metrics::NODE_DISK_USAGE
                .with_label_values::<&str>(&[])
                .set(total_used as i64);
        }

        tokio::time::sleep(time::Duration::from_secs(60)).await;
    }
}

#[cfg(test)]
mod memory_ledger_tests {
    use super::*;

    #[test]
    fn off_has_no_sampling_clock_and_observe_uses_configured_period() {
        let mut cfg = config::QueryMemoryLedgerConfig::from_lookup(|_| Ok(None)).unwrap();
        assert_eq!(memory_ledger_sample_period(&cfg), None);
        cfg.mode = config::QueryMemoryLedgerMode::Observe;
        assert_eq!(
            memory_ledger_sample_period(&cfg),
            Some(time::Duration::from_millis(200))
        );
        cfg.sample_interval_ms = 37;
        assert_eq!(
            memory_ledger_sample_period(&cfg),
            Some(time::Duration::from_millis(37))
        );
    }
}
