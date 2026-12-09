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

//! The querier's memory picture in two numbers. At startup: the sum of the
//! RAM ceilings that are each configured on their own, against the memory
//! ledger target and the memory limit. At run time: the memory that none of
//! the tracked budgets holds.
//!
//! Observation only. Nothing here refuses to start, rescales a ceiling or
//! gates a query.

use std::str::FromStr;

use prometheus::core::Collector;

use crate::{Config, meta::cluster::Role, metrics, utils::size::bytes_to_human_readable};

/// One configured RAM ceiling, as resolved at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ceiling {
    pub name: &'static str,
    /// The setting that sizes it.
    pub env: &'static str,
    pub bytes: u64,
}

/// The search RAM ceilings of one node and what they are measured against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CeilingSummary {
    pub ceilings: Vec<Ceiling>,
    /// Sum of `ceilings`.
    pub total: u64,
    pub memory_limit: u64,
    /// The memory ledger's anonymous-memory target, when the ledger has one.
    pub ledger_target: Option<u64>,
}

impl CeilingSummary {
    /// Read the ceilings from a config whose checks have all run: every value
    /// is the resolved one, in the unit its owner enforces.
    pub fn from_config(cfg: &Config, ledger_target: Option<u64>) -> Self {
        const MIB: u64 = 1024 * 1024;
        let bytes = |value: usize| value as u64;
        let ceilings = vec![
            Ceiling {
                // Without the shared pool every query context gets a pool of
                // this size, so the ceiling is per query, not per process. It
                // is counted once either way. (The search crate floors the
                // pool at 256 MiB.)
                name: if cfg.memory_cache.datafusion_shared_query_pool {
                    "datafusion_pool"
                } else {
                    "datafusion_pool_per_query"
                },
                env: "ZO_MEMORY_CACHE_DATAFUSION_MAX_SIZE",
                bytes: bytes(cfg.memory_cache.datafusion_max_size),
            },
            Ceiling {
                name: "vix_eval",
                env: "ZO_VIX_EVAL_MAX_BYTES",
                bytes: bytes(cfg.common.vix_eval_max_bytes),
            },
            Ceiling {
                // Two gates of this size: index evaluation reads and the
                // DataFusion docs scan.
                name: "vix_fetch_gates",
                env: "ZO_VIX_FETCH_MAX_BYTES",
                bytes: bytes(cfg.common.vix_fetch_max_bytes).saturating_mul(2),
            },
            Ceiling {
                name: "vix_reader_cache",
                env: "ZO_VIX_READER_CACHE_MAX_SIZE",
                bytes: bytes(cfg.limit.vix_reader_cache_max_size),
            },
            Ceiling {
                // The one ceiling that stays in MiB after the config checks.
                name: "index_result_cache",
                env: "ZO_INVERTED_INDEX_RESULT_CACHE_MAX_SIZE",
                bytes: if cfg.common.inverted_index_result_cache_enabled {
                    bytes(cfg.limit.inverted_index_result_cache_max_size).saturating_mul(MIB)
                } else {
                    0
                },
            },
            Ceiling {
                name: "file_stat_cache",
                env: "ZO_DATAFUSION_FILE_STAT_CACHE_MAX_SIZE",
                bytes: bytes(cfg.limit.datafusion_file_stat_cache_max_size),
            },
            Ceiling {
                name: "bloom_footer_cache",
                env: "ZO_BLOOM_FOOTER_CACHE_MAX_SIZE",
                bytes: bytes(cfg.limit.bloom_footer_cache_max_size),
            },
            Ceiling {
                name: "bloom_body_cache",
                env: "ZO_BLOOM_BODY_CACHE_MAX_SIZE",
                bytes: bytes(cfg.limit.bloom_body_cache_max_size),
            },
            Ceiling {
                name: "file_bloom_cache",
                env: "ZO_VIX_FILE_BLOOM_CACHE_MAX_SIZE",
                bytes: bytes(cfg.limit.vix_file_bloom_cache_max_size),
            },
            Ceiling {
                name: "segment_scan_pool",
                env: "ZO_SEGMENT_SCAN_POOL_BYTES",
                bytes: bytes(cfg.limit.segment_scan_pool_bytes),
            },
            Ceiling {
                // The downloader caps its byte gate at u32::MAX permits.
                name: "background_download",
                env: "ZO_CACHE_LATEST_FILES_DOWNLOAD_MAX_BYTES",
                bytes: bytes(cfg.common.cache_latest_files_download_max_bytes).min(u32::MAX as u64),
            },
            Ceiling {
                // `max_size` is per bucket after the config checks.
                name: "memory_cache",
                env: "ZO_MEMORY_CACHE_MAX_SIZE",
                bytes: if cfg.memory_cache.enabled {
                    bytes(cfg.memory_cache.max_size)
                        .saturating_mul(bytes(cfg.memory_cache.bucket_num))
                } else {
                    0
                },
            },
        ];
        let total = ceilings
            .iter()
            .fold(0u64, |total, ceiling| total.saturating_add(ceiling.bytes));
        Self {
            ceilings,
            total,
            memory_limit: bytes(cfg.limit.mem_total),
            ledger_target,
        }
    }

    /// What the sum is measured against: the tighter of the ledger target
    /// (when the ledger has one) and the memory limit.
    pub fn reference(&self) -> (&'static str, u64) {
        match self.ledger_target {
            Some(target) if target <= self.memory_limit => ("memory_ledger_target", target),
            _ => ("memory_limit", self.memory_limit),
        }
    }

    /// Bytes by which the sum exceeds [`Self::reference`]; `None` when it fits.
    pub fn overcommit(&self) -> Option<u64> {
        let (_, reference) = self.reference();
        self.total.checked_sub(reference).filter(|over| *over > 0)
    }

    /// The line logged once at startup.
    pub fn info_line(&self) -> String {
        let breakdown: Vec<String> = self
            .ceilings
            .iter()
            .map(|ceiling| format!("{}={}", ceiling.name, human(ceiling.bytes)))
            .collect();
        format!(
            "Memory budget ceilings: total={} ({} bytes) memory_limit={} memory_ledger_target={}; {}",
            human(self.total),
            self.total,
            human(self.memory_limit),
            self.ledger_target.map_or_else(|| "none".to_string(), human),
            breakdown.join(", "),
        )
    }

    /// The warning logged when the sum does not fit; `None` when it fits.
    pub fn warning_line(&self) -> Option<String> {
        let over = self.overcommit()?;
        let (reference_name, reference) = self.reference();
        let breakdown: Vec<String> = self
            .ceilings
            .iter()
            .filter(|ceiling| ceiling.bytes > 0)
            .map(|ceiling| {
                format!(
                    "{}={} ({})",
                    ceiling.name,
                    human(ceiling.bytes),
                    ceiling.env
                )
            })
            .collect();
        // the limit is named once: as the reference, or beside the target
        let limit = if reference == self.memory_limit {
            String::new()
        } else {
            format!(" (memory_limit={})", human(self.memory_limit))
        };
        Some(format!(
            "Memory budget ceilings are over-committed: total={} exceeds {reference_name}={} by \
             {}{limit}; every budget can stay within its own ceiling while the process runs out \
             of memory. Startup continues and nothing is rescaled. Ceilings: {}",
            human(self.total),
            human(reference),
            human(over),
            breakdown.join(", "),
        ))
    }
}

fn human(bytes: u64) -> String {
    bytes_to_human_readable(bytes as f64)
}

/// The ceilings above are search budgets: they describe a node that runs
/// searches. Same role parsing as the local node's.
fn has_querier_role(node_role: &str) -> bool {
    node_role
        .split(',')
        .any(|role| matches!(Role::from_str(role), Ok(Role::Querier | Role::All)))
}

/// Log the summed ceilings once and export the sum. Call after the logger is
/// up and every config check has run. Never fails and changes no ceiling: a
/// configuration that does not fit keeps starting, with a warning.
pub fn log_startup(cfg: &Config, ledger_target: Option<u64>) {
    if !has_querier_role(&cfg.common.node_role) {
        return;
    }
    let summary = CeilingSummary::from_config(cfg, ledger_target);
    log::info!("{}", summary.info_line());
    if let Some(warning) = summary.warning_line() {
        log::warn!("{warning}");
    }
    metrics::NODE_MEMORY_BUDGET_CEILING_BYTES
        .with_label_values::<&str>(&[])
        .set(summary.total.min(i64::MAX as u64) as i64);
}

/// Bytes the tracked search budgets hold right now: the shared DataFusion
/// pool's reservations, the VIX evaluation gate, the reader, result, bloom
/// footer, per-file bloom section and memory caches, segment scan retention
/// and Flight payloads, plus `file_stat` (the file statistics cache, whose
/// size its owner reports).
///
/// The gauges are read through `collect`, which never creates a missing
/// series. They overlap: an evaluation that leases a cached reader charges the
/// reader's size to the evaluation gate while the reader cache counts it too.
/// The sum is therefore an upper bound of what the budgets hold.
pub fn held_bytes(file_stat: Option<u64>) -> i64 {
    let gauges: [&dyn Collector; 9] = [
        &*metrics::DATAFUSION_SHARED_RESERVED_BYTES,
        &*metrics::VIX_EVAL_MEMORY_BYTES,
        &*metrics::VIX_READER_CACHE_MEMORY_BYTES,
        &*metrics::VIX_RESULT_CACHE_MEMORY_USAGE,
        &*metrics::BLOOM_FOOTER_CACHE_BYTES,
        &*metrics::VIX_FILE_BLOOM_RESIDENT_BYTES,
        &*metrics::QUERY_MEMORY_CACHE_USED_BYTES,
        &*metrics::SEGMENT_SCAN_RETAINED_BYTES,
        &*metrics::FLIGHT_ENCODED_BYTES,
    ];
    let tracked: f64 = gauges
        .iter()
        .flat_map(|gauge| gauge.collect())
        .flat_map(|family| family.get_metric().to_vec())
        .filter(|metric| metric.gauge.is_some())
        .map(|metric| metric.get_gauge().value())
        .sum();
    (tracked as i64).saturating_add(clamp(file_stat.unwrap_or(0)))
}

/// `usage` minus what the budgets hold; `None` when there is no usage sample.
/// Negative when the overlapping budgets hold more than the usage shows.
pub fn unaccounted_bytes(usage: Option<u64>, held: i64) -> Option<i64> {
    usage.map(|usage| clamp(usage).saturating_sub(held))
}

/// Export the memory no tracked budget holds, once per usage basis: the own
/// cgroup's anonymous memory and the process RSS. A basis without a sample is
/// removed, never reported as zero.
pub fn publish_unaccounted(
    cgroup_anon: Option<u64>,
    process_rss: Option<u64>,
    file_stat: Option<u64>,
) {
    let held = held_bytes(file_stat);
    for (basis, usage) in [("cgroup_anon", cgroup_anon), ("process_rss", process_rss)] {
        match unaccounted_bytes(usage, held) {
            Some(bytes) => metrics::NODE_MEMORY_UNACCOUNTED_BYTES
                .with_label_values(&[basis])
                .set(bytes),
            None => {
                let _ = metrics::NODE_MEMORY_UNACCOUNTED_BYTES.remove_label_values(&[basis]);
            }
        }
    }
}

fn clamp(bytes: u64) -> i64 {
    bytes.min(i64::MAX as u64) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1024 * 1024;
    const GIB: usize = 1024 * MIB;

    /// A resolved querier config that fits a 24 GiB container.
    fn fitting_config() -> Config {
        let mut cfg = Config::default();
        cfg.common.node_role = "querier".to_string();
        cfg.limit.mem_total = 24 * GIB;
        cfg.memory_cache.datafusion_shared_query_pool = true;
        cfg.memory_cache.datafusion_max_size = 8 * GIB;
        cfg.common.vix_eval_max_bytes = GIB;
        cfg.common.vix_fetch_max_bytes = 256 * MIB;
        cfg.limit.vix_reader_cache_max_size = 2 * GIB;
        cfg.common.inverted_index_result_cache_enabled = true;
        cfg.limit.inverted_index_result_cache_max_size = 256; // MiB
        cfg.limit.datafusion_file_stat_cache_max_size = GIB;
        cfg.limit.bloom_footer_cache_max_size = 245 * MIB;
        cfg.limit.segment_scan_pool_bytes = 3 * GIB;
        cfg.common.cache_latest_files_download_max_bytes = GIB;
        cfg
    }

    fn ceiling(summary: &CeilingSummary, name: &str) -> u64 {
        summary
            .ceilings
            .iter()
            .find(|ceiling| ceiling.name == name)
            .unwrap_or_else(|| panic!("no ceiling named {name}"))
            .bytes
    }

    #[test]
    fn a_configuration_that_fits_does_not_warn() {
        let target = 18 * GIB as u64;
        let summary = CeilingSummary::from_config(&fitting_config(), Some(target));
        // 8 + 1 + 0.5 + 2 + 0.25 + 1 + 245 MiB + 3 + 1 GiB
        assert_eq!(summary.total, (16 * GIB + 768 * MIB + 245 * MIB) as u64);
        assert_eq!(
            summary.total,
            summary
                .ceilings
                .iter()
                .map(|ceiling| ceiling.bytes)
                .sum::<u64>()
        );
        assert_eq!(summary.reference(), ("memory_ledger_target", target));
        assert_eq!(summary.overcommit(), None);
        assert_eq!(summary.warning_line(), None);
        let info = summary.info_line();
        assert!(info.contains("total=16.99 GB"), "{info}");
        assert!(info.contains("memory_ledger_target=18.00 GB"), "{info}");
        assert!(info.contains("vix_fetch_gates=512.00 MB"), "{info}");
    }

    #[test]
    fn the_sum_is_measured_against_the_tighter_reference() {
        let mut cfg = fitting_config();
        // exactly at the target fits; one byte more does not
        let total = CeilingSummary::from_config(&cfg, None).total;
        let at_target = CeilingSummary::from_config(&cfg, Some(total));
        assert_eq!(at_target.overcommit(), None);
        let over_target = CeilingSummary::from_config(&cfg, Some(total - 1));
        assert_eq!(over_target.overcommit(), Some(1));
        let warning = over_target.warning_line().unwrap();
        assert!(
            warning.contains("exceeds memory_ledger_target="),
            "{warning}"
        );

        // no ledger target (ledger off): the memory limit is the reference
        let no_target = CeilingSummary::from_config(&cfg, None);
        assert_eq!(no_target.reference(), ("memory_limit", 24 * GIB as u64));
        assert_eq!(no_target.overcommit(), None);
        assert!(no_target.info_line().contains("memory_ledger_target=none"));
        cfg.limit.mem_total = 16 * GIB;
        let over_limit = CeilingSummary::from_config(&cfg, None);
        assert_eq!(over_limit.overcommit(), Some(total - 16 * GIB as u64));
        let warning = over_limit.warning_line().unwrap();
        assert!(
            warning.contains("exceeds memory_limit=16.00 GB"),
            "{warning}"
        );

        // a configured target above the limit cannot hide an over-commit
        let loose_target = CeilingSummary::from_config(&cfg, Some(64 * GIB as u64));
        assert_eq!(loose_target.reference(), ("memory_limit", 16 * GIB as u64));
        assert!(loose_target.overcommit().is_some());
    }

    #[test]
    fn each_ceiling_is_counted_in_the_unit_its_owner_enforces() {
        let mut cfg = fitting_config();
        let summary = CeilingSummary::from_config(&cfg, None);
        // two fetch gates of the configured size
        assert_eq!(ceiling(&summary, "vix_fetch_gates"), 512 * MIB as u64);
        // the result cache size stays in MiB in the config
        assert_eq!(ceiling(&summary, "index_result_cache"), 256 * MIB as u64);
        // a disabled memory cache bounds nothing
        assert_eq!(ceiling(&summary, "memory_cache"), 0);
        // per-file bloom sections: resolved bytes; off (0) bounds nothing
        assert_eq!(ceiling(&summary, "file_bloom_cache"), 0);
        let mut held = fitting_config();
        held.limit.vix_file_bloom_cache_max_size = 256 * MIB;
        let held = CeilingSummary::from_config(&held, None);
        assert_eq!(ceiling(&held, "file_bloom_cache"), 256 * MIB as u64);
        assert_eq!(held.total, summary.total + 256 * MIB as u64);
        assert_eq!(ceiling(&summary, "bloom_body_cache"), 0);
        let mut body = fitting_config();
        body.limit.bloom_body_cache_max_size = 256 * MIB;
        let body = CeilingSummary::from_config(&body, None);
        assert_eq!(ceiling(&body, "bloom_body_cache"), 256 * MIB as u64);
        assert_eq!(body.total, summary.total + 256 * MIB as u64);

        cfg.common.inverted_index_result_cache_enabled = false;
        cfg.memory_cache.enabled = true;
        cfg.memory_cache.max_size = 128 * MIB; // per bucket
        cfg.memory_cache.bucket_num = 16;
        cfg.common.cache_latest_files_download_max_bytes = 8 * GIB;
        cfg.memory_cache.datafusion_shared_query_pool = false;
        let changed = CeilingSummary::from_config(&cfg, None);
        assert_eq!(ceiling(&changed, "index_result_cache"), 0);
        assert_eq!(ceiling(&changed, "memory_cache"), 2 * GIB as u64);
        assert_eq!(ceiling(&changed, "background_download"), u32::MAX as u64);
        // the per-query pool is named as such and still counted once
        assert_eq!(
            ceiling(&changed, "datafusion_pool_per_query"),
            8 * GIB as u64
        );
        assert_eq!(
            changed.total,
            summary.total - 256 * MIB as u64 + 2 * GIB as u64 + u32::MAX as u64 - GIB as u64
        );
        // ceilings that bound nothing are left out of the warning's list
        cfg.limit.mem_total = GIB;
        let warning = CeilingSummary::from_config(&cfg, None)
            .warning_line()
            .unwrap();
        assert!(!warning.contains("index_result_cache"), "{warning}");
        assert!(
            warning.contains("memory_cache=2.00 GB (ZO_MEMORY_CACHE_MAX_SIZE)"),
            "{warning}"
        );
    }

    #[test]
    fn only_nodes_that_run_searches_report_the_ceilings() {
        for role in ["querier", "all", "ingester,querier", "compactor,all"] {
            assert!(has_querier_role(role), "{role}");
        }
        for role in ["ingester", "compactor", "router,alertmanager", ""] {
            assert!(!has_querier_role(role), "{role}");
        }

        let gauge = metrics::NODE_MEMORY_BUDGET_CEILING_BYTES.with_label_values::<&str>(&[]);
        let mut cfg = fitting_config();
        cfg.common.node_role = "ingester".to_string();
        gauge.set(-1);
        log_startup(&cfg, None);
        assert_eq!(gauge.get(), -1);
        cfg.common.node_role = "querier".to_string();
        log_startup(&cfg, None);
        assert_eq!(
            gauge.get(),
            CeilingSummary::from_config(&cfg, None).total as i64
        );
    }

    #[test]
    fn unaccounted_is_usage_minus_held_and_absent_without_a_sample() {
        assert_eq!(unaccounted_bytes(Some(10_000), 4_000), Some(6_000));
        // overlapping budgets can hold more than the usage shows
        assert_eq!(unaccounted_bytes(Some(1_000), 4_000), Some(-3_000));
        assert_eq!(unaccounted_bytes(None, 4_000), None);
        assert_eq!(unaccounted_bytes(Some(u64::MAX), i64::MIN), Some(i64::MAX));
    }

    /// The gauges below are process-global; no other test in this crate
    /// writes them, and every assertion is on a difference.
    #[test]
    fn held_bytes_follow_the_tracked_gauges_and_the_unaccounted_gauge_follows_them() {
        let before = held_bytes(None);
        metrics::DATAFUSION_SHARED_RESERVED_BYTES.add(3_000);
        metrics::VIX_EVAL_MEMORY_BYTES
            .with_label_values::<&str>(&[])
            .add(500);
        metrics::FLIGHT_ENCODED_BYTES.add(70);
        assert_eq!(held_bytes(None) - before, 3_570);
        assert_eq!(held_bytes(Some(30)) - before, 3_600);

        let held = held_bytes(Some(30));
        publish_unaccounted(Some(1 << 30), None, Some(30));
        let gauge = &metrics::NODE_MEMORY_UNACCOUNTED_BYTES;
        assert_eq!(
            gauge.with_label_values(&["cgroup_anon"]).get(),
            (1 << 30) - held
        );
        // a basis without a sample has no series
        let series = |basis: &str| {
            gauge
                .collect()
                .iter()
                .flat_map(|family| family.get_metric().to_vec())
                .any(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.value() == basis)
                })
        };
        assert!(series("cgroup_anon"));
        assert!(!series("process_rss"));
        publish_unaccounted(None, Some(2 << 30), Some(30));
        assert!(!series("cgroup_anon"));
        assert_eq!(
            gauge.with_label_values(&["process_rss"]).get(),
            (2 << 30) - held
        );

        metrics::DATAFUSION_SHARED_RESERVED_BYTES.sub(3_000);
        metrics::VIX_EVAL_MEMORY_BYTES
            .with_label_values::<&str>(&[])
            .sub(500);
        metrics::FLIGHT_ENCODED_BYTES.sub(70);
    }
}
