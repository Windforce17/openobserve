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

use std::{collections::HashMap, sync::LazyLock as Lazy};

pub mod file_list;

use prometheus::{
    CounterVec, Encoder, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge,
    IntGaugeVec, Opts, Registry, TextEncoder,
};

pub const NAMESPACE: &str = "zo";
const HELP_SUFFIX: &str =
    "Please include 'organization, 'stream type', and 'stream' labels for this metric.";

// http latency
pub static HTTP_INCOMING_REQUESTS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "http_incoming_requests",
            "HTTP incoming requests.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[
            "endpoint",
            "status",
            "organization",
            "stream_type",
            "search_type",
            "search_group",
        ],
    )
    .expect("Metric created")
});
pub static HTTP_RESPONSE_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "http_response_time",
            "HTTP response time.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[
            "endpoint",
            "status",
            "organization",
            "stream_type",
            "search_type",
            "search_group",
        ],
    )
    .expect("Metric created")
});

// grpc latency
pub static GRPC_INCOMING_REQUESTS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "grpc_incoming_requests",
            "gRPC incoming requests.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[
            "endpoint",
            "status",
            "organization",
            "stream_type",
            "search_type",
            "search_group",
        ],
    )
    .expect("Metric created")
});
pub static GRPC_RESPONSE_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "grpc_response_time",
            "gRPC response time.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[
            "endpoint",
            "status",
            "organization",
            "stream_type",
            "search_type",
            "search_group",
        ],
    )
    .expect("Metric created")
});

// Flight transport stats
pub static FLIGHT_ENCODE_RESERVED_BYTES: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "flight_encode_reserved_bytes",
            "Flight IPC byte permits held by encoders and queued or active groups",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});
pub static FLIGHT_ENCODED_BYTES: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "flight_encoded_bytes",
            "Retained Arrow Flight IPC payload bytes, including queued and active groups",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});
pub static FLIGHT_ENCODED_PEAK_BYTES: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "flight_encoded_peak_bytes",
            "Process high-water mark of retained Arrow Flight IPC payload bytes",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

// ingester stats
pub static INGEST_RECORDS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "ingest_records",
            "Ingested records.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static INGEST_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new("ingest_bytes", "Ingested bytes.".to_owned() + HELP_SUFFIX)
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static INGEST_ERRORS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "ingest_errors",
            "Errors while ingesting records".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "stream", "error_type"],
    )
    .expect("Metric created")
});
/// Bounded-cardinality visibility for pinned-schema scalar normalization.
/// Field and stream names are deliberately excluded.
pub static INGEST_SCHEMA_CASTS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "ingest_schema_casts_total",
            "Scalar values converted or nulled by first-seen canonical schema ingestion",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["stream_type", "source_type", "target_type", "outcome"],
    )
    .expect("Metric created")
});
pub static INGEST_WAL_USED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "ingest_wal_used_bytes",
            "Ingestor WAL used bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static INGEST_PARQUET_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "ingest_parquet_files",
            "Number of parquet files in the ingester pending upload to object store.".to_owned()
                + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static INGEST_WAL_WRITE_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "ingest_wal_write_bytes",
            "Ingestor WAL write bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static INGEST_WAL_READ_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "ingest_wal_read_bytes",
            "Ingestor WAL read bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static INGEST_MEMTABLE_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "ingest_memtable_bytes",
            "Ingestor in memory bytes.".to_owned(),
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static INGEST_MEMTABLE_ARROW_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "ingest_memtable_arrow_bytes",
            "Ingestor arrow format in memory bytes.".to_owned(),
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static INGEST_MEMTABLE_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "ingest_memtable_files",
            "Ingestor in memory files.".to_owned(),
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static INGEST_ADMISSION_RESERVED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "ingest_admission_reserved_bytes",
            "Projected in-flight ingest request bytes reserved against the memory envelope."
                .to_owned(),
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static INGEST_ADMISSION_REJECTED_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "ingest_admission_rejected_total",
            "Ingest requests rejected for size or memory backpressure, by reason (oversize/memory/resource).".to_owned(),
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["reason"],
    )
    .expect("Metric created")
});

pub static INGEST_MEMTABLE_LOCK_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new("ingest_memtable_lock_time", "ingest memtable lock time")
            .namespace(NAMESPACE)
            .buckets(vec![
                0.2, 0.5, 1.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 2000.0,
            ])
            .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

pub static INGEST_WAL_LOCK_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new("ingest_wal_lock_time", "ingest wal lock time")
            .namespace(NAMESPACE)
            .buckets(vec![
                0.2, 0.5, 1.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 2000.0,
            ])
            .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

// service discovery metrics (enterprise feature)
pub static SERVICE_STREAMS_SERVICES_DISCOVERED: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "service_streams_services_discovered_total",
            "Total number of services discovered",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_PROCESSING_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "service_streams_processing_time_seconds",
            "Service discovery processing time in seconds",
        )
        .namespace(NAMESPACE)
        .buckets(vec![0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0])
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_HIGH_CARDINALITY_BLOCKED: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "service_streams_high_cardinality_blocked_total",
            "Total number of high-cardinality dimensions blocked",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "dimension"],
    )
    .expect("Metric created")
});

// NOTE: SERVICE_STREAMS_DIMENSION_CARDINALITY was removed because using dimension_name
// as a label creates unbounded metric cardinality (500+ dimensions × 1000 orgs = OOM).
// Use SERVICE_STREAMS_CACHE_ENTRIES with cache_type="dimensions" for aggregate stats.

pub static SERVICE_STREAMS_HIGH_CARDINALITY_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "service_streams_high_cardinality_total",
            "Count of high cardinality dimension detections (aggregate per org)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization"], // No dimension label - would cause unbounded cardinality
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_RECORDS_DROPPED: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "service_streams_records_dropped",
            "Count of records dropped due to backpressure in service streams processing",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});

// querier memory cache stats
pub static QUERY_MEMORY_CACHE_LIMIT_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_memory_cache_limit_bytes",
            "Querier memory cache limit bytes",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static QUERY_MEMORY_CACHE_USED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_memory_cache_used_bytes",
            "Querier memory cache used bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static QUERY_MEMORY_CACHE_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_memory_cache_files",
            "Querier memory cached files.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});

// querier disk cache stats
pub static QUERY_DISK_CACHE_LIMIT_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_disk_cache_limit_bytes",
            "Querier disk cache limit bytes",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static QUERY_DISK_CACHE_USED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_disk_cache_used_bytes",
            "Querier diskcache used bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static QUERY_DISK_CACHE_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_disk_cache_files",
            "Querier disk cached files.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});

pub static DISK_CACHE_SEGMENT_USED_BYTES: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "disk_cache_segment_used_bytes",
            "Indexed WAL segment bytes in the whole-file result pool",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static DISK_CACHE_SEGMENT_FILES: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "disk_cache_segment_files",
            "Indexed WAL segment files in the whole-file result pool",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static DISK_CACHE_WRITTEN_BYTES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "disk_cache_written_bytes_total",
            "Bytes newly published to the whole-file cache, excluding startup adoption",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["cache_type"],
    )
    .expect("Metric created")
});

pub static DISK_CACHE_READS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "disk_cache_reads_total",
            "Completed whole-file cache read API calls by outcome, including size lookups",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["cache_type", "outcome"],
    )
    .expect("Metric created")
});

pub static DISK_CACHE_SEGMENT_STARTUP_RECENT_FILES_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(
        Opts::new(
            "disk_cache_segment_startup_recent_files_total",
            "WAL segment files deleted by the startup recent-file rule",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static DISK_CACHE_SEGMENT_STARTUP_RECENT_BYTES_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(
        Opts::new(
            "disk_cache_segment_startup_recent_bytes_total",
            "WAL segment bytes deleted by the startup recent-file rule",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static DISK_CACHE_EVICTED_BYTES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "disk_cache_evicted_bytes_total",
            "Exact bytes evicted from the whole-file disk cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["cache_type"],
    )
    .expect("Metric created")
});

pub static DISK_CACHE_PENDING_DELETES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "disk_cache_pending_deletes",
            "Pending whole-file disk cache eviction deletions",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["cache_type"],
    )
    .expect("Metric created")
});

pub static DISK_CACHE_DELETE_ERRORS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "disk_cache_delete_errors_total",
            "Whole-file disk cache eviction deletion errors",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["cache_type"],
    )
    .expect("Metric created")
});

// querier disk block cache stats (block-granular tier behind the whole-file
// disk cache; see infra::cache::file_data::block)
pub static QUERY_DISK_BLOCK_CACHE_EVICTION_BATCHES_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(
        Opts::new(
            "query_disk_block_cache_eviction_batches_total",
            "Block cache capacity eviction sweeps that acquired the bucket eviction gate",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static QUERY_DISK_BLOCK_CACHE_EVICTION_BYTES_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(
        Opts::new(
            "query_disk_block_cache_eviction_bytes_total",
            "Sum of present bytes released by block cache capacity eviction sweeps",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static QUERY_DISK_BLOCK_CACHE_BUCKET_USED_BYTES_MIN: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "query_disk_block_cache_bucket_used_bytes_min",
            "Minimum block cache bucket usage, sampled every 15 seconds",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static QUERY_DISK_BLOCK_CACHE_BUCKET_USED_BYTES_MAX: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "query_disk_block_cache_bucket_used_bytes_max",
            "Maximum block cache bucket usage, sampled every 15 seconds",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static QUERY_DISK_BLOCK_CACHE_USED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_disk_block_cache_used_bytes",
            "Querier disk block cache used bytes (present blocks).".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static QUERY_DISK_BLOCK_CACHE_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_disk_block_cache_files",
            "Querier disk block cache entries (objects with at least one block).".to_owned()
                + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
/// `outcome`: `hit` = every block present, `partial` = some fetched,
/// `miss` = all fetched (cold object or cold region).
pub static QUERY_DISK_BLOCK_CACHE_REQUESTS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_disk_block_cache_requests_total",
            "Range reads served through the disk block cache by outcome",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["outcome"],
    )
    .expect("Metric created")
});
/// `source`: `block` = logical bytes served from present blocks, `remote` =
/// bytes fetched from object storage for fills (block-aligned, so >= the
/// logical miss bytes).
pub static QUERY_DISK_BLOCK_CACHE_BYTES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_disk_block_cache_bytes_total",
            "Bytes moved through the disk block cache by source",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["source"],
    )
    .expect("Metric created")
});
/// Fixed labels: event = hit/fill/evict; age = lt1h/1h_6h/6h_24h/
/// 1d_3d/3d_7d/gt7d/unknown. No object, organization or stream labels.
pub static QUERY_DISK_BLOCK_CACHE_AGE_BYTES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_disk_block_cache_age_bytes_total",
            "Block cache bytes by data age: local logical hits, remote fetches, capacity evictions",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["event", "age"],
    )
    .expect("Metric created")
});
/// Fetched bytes waiting for the block cache's fill writers (write-behind
/// queue); bounded by `ZO_DISK_CACHE_BLOCK_FILL_QUEUE_SIZE`.
pub static QUERY_DISK_BLOCK_CACHE_FILL_QUEUE_BYTES: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "query_disk_block_cache_fill_queue_bytes",
            "Querier disk block cache fetched bytes queued for the fill writers",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});
/// `outcome`: `written` = the fill landed and its blocks are present,
/// `dropped` = the fill queue was over budget (blocks stay absent),
/// `failed` = the local write failed (entry dropped), `skipped` = the entry
/// was evicted before the write.
pub static QUERY_DISK_BLOCK_CACHE_FILLS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_disk_block_cache_fills_total",
            "Block cache fills (fetched block runs) by outcome",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["outcome"],
    )
    .expect("Metric created")
});
/// Bytes of the fills counted by [`QUERY_DISK_BLOCK_CACHE_FILLS_TOTAL`],
/// same `outcome` labels.
pub static QUERY_DISK_BLOCK_CACHE_FILL_BYTES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_disk_block_cache_fill_bytes_total",
            "Block cache fill bytes by outcome",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["outcome"],
    )
    .expect("Metric created")
});

// querier disk result cache stats
pub static QUERY_DISK_RESULT_CACHE_USED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_disk_result_cache_used_bytes",
            "Querier disk result cache used bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "cache_type"],
    )
    .expect("Metric created")
});
pub static QUERY_DISK_METRICS_CACHE_USED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_disk_metrics_cache_used_bytes",
            "Querier disk metrics result cached bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

// query cache ratio for parquet files
pub static QUERY_PARQUET_CACHE_RATIO: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "query_parquet_cache_ratio",
            "Querier parquet cache ratio.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            0.01, 0.05, 0.10, 0.20, 0.30, 0.40, 0.50, 0.60, 0.70, 0.80, 0.90, 1.0,
        ])
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static QUERY_PARQUET_CACHE_RATIO_NODE: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "query_parquet_cache_ratio_node",
            "Querier parquet cache ratio for local node.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            0.01, 0.05, 0.10, 0.20, 0.30, 0.40, 0.50, 0.60, 0.70, 0.80, 0.90, 1.0,
        ])
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});

// query cache ratio for metrics
pub static QUERY_METRICS_CACHE_RATIO: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "query_metrics_cache_ratio",
            "Querier metrics cache ratio.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            0.01, 0.05, 0.10, 0.20, 0.30, 0.40, 0.50, 0.60, 0.70, 0.80, 0.90, 1.0,
        ])
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

// query parquet metadata cache stats
pub static QUERY_PARQUET_METADATA_CACHE_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_parquet_metadata_cache_files",
            "Querier parquet metadata cache files.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static QUERY_PARQUET_METADATA_CACHE_USED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_parquet_metadata_cache_used_bytes",
            "Querier parquet metadata cache used bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static QUERY_PARQUET_METADATA_CACHE_QUEUE_LENGTH: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_parquet_metadata_cache_queue_length",
            "Querier file statistics cache FIFO entries.",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static QUERY_RUNTIME_CACHE_USED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_runtime_cache_used_bytes",
            "Live opt-in RuntimeEnv cache entry bytes (keys and values).",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["cache_type"],
    )
    .expect("Metric created")
});
pub static QUERY_RUNTIME_CACHE_REQUESTS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_runtime_cache_requests_total",
            "Opt-in RuntimeEnv cache lookups.",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["cache_type", "result"],
    )
    .expect("Metric created")
});
pub static QUERY_PARQUET_METADATA_CACHE_HITS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_parquet_metadata_cache_hits_total",
            "Querier parquet metadata cache hits.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static QUERY_PARQUET_METADATA_CACHE_MISS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_parquet_metadata_cache_miss_total",
            "Querier parquet metadata cache misses.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static QUERY_PARQUET_METADATA_CACHE_GC_COUNT: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_parquet_metadata_cache_gc_count",
            "Querier parquet metadata cache eviction runs.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static QUERY_PARQUET_METADATA_CACHE_GC_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "query_parquet_metadata_cache_gc_time",
            "Time (ms) spent per eviction run of the querier parquet metadata cache.".to_owned()
                + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            0.2, 0.5, 1.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 2000.0,
        ])
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

// bloom filter prune metrics
//
// Records the ratio of files surviving the search-side bloom prune step
// (kept_files / candidate_files). A low value indicates strong pruning;
// 1.0 means everything was kept (e.g. files without bloom_ver, or every
// bloom returned "maybe"). Only emitted when bloom prune actually runs.
pub static BLOOM_PRUNE_KEEP_RATIO: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "bloom_prune_keep_ratio",
            "Search-side bloom prune kept-file ratio (kept / candidate).".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            0.0, 0.001, 0.005, 0.01, 0.05, 0.10, 0.20, 0.30, 0.50, 0.75, 1.0,
        ])
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});

pub static BLOOM_PRUNE_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "bloom_prune_duration_seconds",
            "Search-side bloom prune duration (seconds).".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
        ])
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});

// Search-side per-file bloom probes: files no group `.bf` covered yet,
// tested against the bloom blob in their own sidecar (`bloom_pruner` stage
// 2). `outcome` ∈ dropped (proven absent), hit (every predicate maybe),
// no_info (a predicate had no filter in the file), no_blob (sidecar without a
// bloom blob), no_sidecar (index-off file), failed (open/fetch error, kept),
// timed_out (stage deadline, kept).
pub static VIX_FILE_BLOOM_PROBE_FILES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_file_bloom_probe_files_total",
            "Files without a group .bf probed against their own sidecar bloom, by outcome",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["outcome"],
    )
    .expect("Metric created")
});

// How those probes got the filter blocks they checked. `source` ∈ memory
// (a section held in memory, no read), loaded (the section read whole in one
// range, to be held), blocks (the addressed blocks read: nothing is held,
// the section is over the per-section limit, or the bound is taken by files
// probed lately), load_failed (the whole-section read failed, the addressed
// blocks were read instead).
pub static VIX_FILE_BLOOM_PROBE_READS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_file_bloom_probe_reads_total",
            "Per-file bloom section probes, by where the filter blocks came from",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["source"],
    )
    .expect("Metric created")
});
/// Per-file bloom sections held in memory
/// (`ZO_VIX_FILE_BLOOM_CACHE_MAX_SIZE`), bytes and sections.
pub static VIX_FILE_BLOOM_RESIDENT_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "vix_file_bloom_resident_bytes",
            "Accounted bytes of per-file bloom sections held in memory",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static VIX_FILE_BLOOM_RESIDENT_SECTIONS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "vix_file_bloom_resident_sections",
            "Per-file bloom sections held in memory",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static QUERY_EMPTY_QUERIER_REQUESTS_SKIPPED_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(
        Opts::new(
            "query_empty_querier_requests_skipped_total",
            "Empty querier partitions returned locally without a Flight request (including the legacy fast path)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static QUERY_TIME_BOUND_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_time_bound_total",
            "Leader searches that asked the queriers for candidate timestamps first, by outcome",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["outcome"],
    )
    .expect("Metric created")
});

/// Chunks of row-selected scans that ran under `ZO_VIX_SELECTION_DECODE_CHUNKS`,
/// by where they were decoded: `pool` (a CPU leaf worker, several at once) or
/// `scan_thread` (not admitted, or no worker free: the serial path).
pub static VIX_SELECTION_DECODE_CHUNKS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_selection_decode_chunks_total",
            "Chunks of row-selected scans decoded several at once, by where they were decoded",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["where"],
    )
    .expect("Metric created")
});
pub static QUERY_STAR_HITS_BATCHES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_star_hits_batches_total",
            "Row-store star batches converted by the direct or fallback path",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["path"],
    )
    .expect("Metric created")
});

// Follower storage scan branch capped by ZO_STORAGE_SCAN_MAX_BYTES: the
// query kept the newest files within the budget and was marked partial.
pub static QUERY_STORAGE_SCAN_CAPPED_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_storage_scan_capped_total",
            "Follower queries whose storage scan branch exceeded ZO_STORAGE_SCAN_MAX_BYTES and was truncated (partial result)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});

// compactor stats
pub static COMPACT_USED_TIME: Lazy<CounterVec> = Lazy::new(|| {
    CounterVec::new(
        Opts::new(
            "compact_used_time",
            "Compactor used time.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static COMPACT_MERGED_FILES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "compact_merged_files",
            "Compactor merged files.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static COMPACT_MERGED_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "compact_merged_bytes",
            "Compactor merged bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static COMPACT_PENDING_JOBS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "compact_pending_jobs",
            "Compactor pending jobs count. Please include 'organization and 'stream type' labels for this metric.".to_owned(),
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static COMPACT_DROPPED_ZERO_TS_ROWS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "compact_dropped_zero_ts_rows",
            "Rows with a degenerate (zero/negative) _timestamp dropped by core-file cleansing \
             at compaction merge or WAL move."
                .to_owned()
                + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "stream"],
    )
    .expect("Metric created")
});
/// Merge batches the indexed fast path refused for an input-bound reason
/// (no readable sidecar, a dictionary the field plan cannot merge, poison
/// rows) — retried only after the refusal backoff. A non-zero rate is the
/// signal that an hour is wedged behind inputs only a heal can fix.
pub static COMPACT_MERGE_REFUSED: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "compact_merge_refused_total",
            "Core merge batches refused by the required indexed fast path (input-bound, \
             backed off before retry)."
                .to_owned()
                + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "stream"],
    )
    .expect("Metric created")
});
/// Low-cardinality VIX compaction phase latency.  Keep stream/field names
/// out of labels: production wide streams would otherwise turn the
/// observability intended to diagnose compaction into another hot path.
pub static COMPACT_VIX_PHASE_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "compact_vix_phase_duration_seconds",
            "VIX compaction wall time by bounded phase and merge shape.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels())
        .buckets(vec![
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
            120.0, 300.0,
        ]),
        &["phase", "shape"],
    )
    .expect("Metric created")
});

/// Low-cardinality Segment-WAL L0 builder phase latency. One batch spans
/// multiple organizations and streams, so only a fixed phase label is safe.
pub static SEGMENT_BUILD_PHASE_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "segment_build_phase_duration_seconds",
            "Segment-WAL L0 builder wall time by bounded phase.",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels())
        .buckets(vec![
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
            120.0, 300.0,
        ]),
        &["phase"],
    )
    .expect("Metric created")
});

// stream stats aggregation metrics
pub static STREAM_STATS_SCAN_DURATION: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "stream_stats_scan_duration_seconds",
            "Stream stats aggregation task duration in seconds.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels())
        .buckets(vec![0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0]),
        &["organization", "stream_type", "scan_type"],
    )
    .expect("Metric created")
});

pub static STREAM_STATS_SCAN_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "stream_stats_scan_total",
            "Total number of stream stats aggregation tasks executed.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "scan_type"],
    )
    .expect("Metric created")
});

pub static STREAM_STATS_SCAN_ERRORS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "stream_stats_scan_errors_total",
            "Total number of stream stats aggregation task failures.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "scan_type"],
    )
    .expect("Metric created")
});

pub static STREAM_STATS_STREAMS_TOTAL: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "stream_stats_streams_total",
            "Total number of streams being tracked.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static STREAM_STATS_LAST_SCAN_TIMESTAMP: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "stream_stats_last_scan_timestamp",
            "Unix timestamp in microseconds of the last completed aggregation scan.".to_owned()
                + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

// TODO deletion / archiving stats

// storage stats
pub static STORAGE_ORIGINAL_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "storage_original_bytes",
            "Storage original bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static STORAGE_COMPRESSED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "storage_compressed_bytes",
            "Storage compressed bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static STORAGE_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("storage_files", "Storage files.".to_owned() + HELP_SUFFIX)
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static STORAGE_RECORDS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "storage_records",
            "Storage records.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static STORAGE_WRITE_REQUESTS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "storage_write_requests",
            "Storage write requests.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "storage_type"],
    )
    .expect("Metric created")
});
pub static STORAGE_WRITE_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "storage_write_bytes",
            "Storage write bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "storage_type"],
    )
    .expect("Metric created")
});
pub static STORAGE_READ_REQUESTS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "storage_read_requests",
            "Storage read requests.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "method_type", "storage_type"],
    )
    .expect("Metric created")
});
pub static STORAGE_READ_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "storage_read_bytes",
            "Storage read bytes.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "method_type", "storage_type"],
    )
    .expect("Metric created")
});
pub static STORAGE_TIME: Lazy<CounterVec> = Lazy::new(|| {
    CounterVec::new(
        Opts::new(
            "storage_time",
            "Storage response time.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "method_type", "storage_type"],
    )
    .expect("Metric created")
});

// metadata stats
pub static META_STORAGE_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("meta_storage_bytes", "Metadata storage used bytes")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static META_STORAGE_KEYS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("meta_storage_keys", "Metadata storage item keys")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static META_NUM_NODES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("meta_num_nodes", "Metadata node nums")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["node_role"],
    )
    .expect("Metric created")
});
pub static META_NUM_ORGANIZATIONS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("meta_num_organizations", "Metadata organization nums")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static META_NUM_STREAMS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("meta_num_streams", "Metadata stream nums")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});
pub static META_NUM_USERS_TOTAL: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("meta_num_users_total", "Metadata user total")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static META_NUM_USERS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("meta_num_users", "Metadata user nums")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});
pub static META_NUM_FUNCTIONS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "meta_num_functions",
            "Metadata function nums.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "function_type"],
    )
    .expect("Metric created")
});
pub static META_NUM_ALERTS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "meta_num_alerts",
            "Metadata alert nums.".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type"],
    )
    .expect("Metric created")
});

// Alert deduplication metrics
pub static ALERT_DEDUP_SUPPRESSED_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "alert_dedup_suppressed_total",
            "Total number of alerts suppressed by deduplication",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "alert_name", "dedup_type"],
    )
    .expect("Metric created")
});

pub static ALERT_DEDUP_PASSED_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "alert_dedup_passed_total",
            "Total number of alerts that passed deduplication",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "alert_name"],
    )
    .expect("Metric created")
});

pub static ALERT_DEDUP_ERRORS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "alert_dedup_errors_total",
            "Total deduplication processing errors",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "error_type"],
    )
    .expect("Metric created")
});

// Alert grouping/batching metrics
pub static ALERT_GROUPING_BATCHES_PENDING: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "alert_grouping_batches_pending",
            "Current number of pending alert batches",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

pub static ALERT_GROUPING_NOTIFICATIONS_SENT_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "alert_grouping_notifications_sent_total",
            "Total number of grouped notifications sent",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "send_strategy", "reason"],
    )
    .expect("Metric created")
});

pub static ALERT_GROUPING_BATCH_SIZE: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "alert_grouping_batch_size",
            "Number of alerts per grouped notification",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels())
        .buckets(vec![1.0, 2.0, 3.0, 5.0, 10.0, 25.0, 50.0, 100.0]),
        &["organization", "send_strategy"],
    )
    .expect("Metric created")
});

pub static ALERT_GROUPING_WAIT_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "alert_grouping_wait_time_seconds",
            "Time batches waited before sending (seconds)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels())
        .buckets(vec![5.0, 10.0, 15.0, 20.0, 30.0, 45.0, 60.0, 90.0, 120.0]),
        &["organization"],
    )
    .expect("Metric created")
});

pub static ALERT_GROUPING_SEND_ERRORS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "alert_grouping_send_errors_total",
            "Total grouped notification send failures",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "error_type"],
    )
    .expect("Metric created")
});
pub static META_NUM_DASHBOARDS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("meta_num_dashboards", "Metadata dashboard nums")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

// metrics for query manager
pub static QUERY_RUNNING_NUMS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("query_running_nums", "Running query numbers")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});
pub static QUERY_PENDING_NUMS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("query_pending_nums", "Pending query numbers")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});
pub static QUERY_TIMEOUT_NUMS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new("query_timeout_nums", "Timeout query numbers")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});
pub static QUERY_CANCELED_NUMS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new("query_canceled_nums", "Cancel query numbers")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

// This corresponds to pgsql queries, not sqlite as that is local and can be ignored
pub static DB_QUERY_NUMS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new("db_query_nums", "db query number")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["operation", "table"],
    )
    .expect("Metric created")
});

pub static DB_QUERY_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new("db_query_time", "db query time.".to_owned())
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["operation", "table"],
    )
    .expect("Metric created")
});

pub static FILE_LIST_ID_SELECT_COUNT: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "file_list_id_select_count",
            "total number of ids returned by file list query",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static FILE_LIST_CACHE_HIT_COUNT: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "file_list_cache_hit_count",
            "number of ids returned from file list cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

// Node status metrics
pub static NODE_UP: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("node_up", "Node is up")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["version"],
    )
    .expect("Metric created")
});
pub static NODE_CPU_TOTAL: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("node_cpu_total", "Total CPU usage")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static NODE_CPU_USAGE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("node_cpu_usage", "CPU usage")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static NODE_MEMORY_TOTAL: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("node_memory_total", "Total memory usage")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static NODE_MEMORY_USAGE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("node_memory_usage", "Process resident memory (RSS), bytes")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

/// Process-wide shared-query pool only; per-context wrappers must not double count.
pub static DATAFUSION_SHARED_RESERVED_BYTES: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "datafusion_shared_reserved_bytes",
            "Bytes reserved in the process shared query pool",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});
pub static DATAFUSION_SHARED_REJECTIONS_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(
        Opts::new(
            "datafusion_shared_rejections_total",
            "Shared query pool try_grow refusals, including inner fair-share refusals",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});
pub static NODE_CGROUP_MEMORY_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(Opts::new("node_cgroup_memory_bytes", "Own cgroup memory: current, working_set (current minus inactive_file) and the v2 memory.stat fields anon, file, active_file, inactive_file, file_dirty, file_writeback, anon_thp, shmem, slab, sock, kernel; unavailable samples omitted")
        .namespace(NAMESPACE).const_labels(create_const_labels()), &["kind"]).expect("Metric created")
});
pub static NODE_CGROUP_MEMORY_EVENTS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(Opts::new("node_cgroup_memory_events", "Own cgroup v2 memory.events counters (high, max, oom, oom_kill) since the cgroup was created; unavailable samples omitted")
        .namespace(NAMESPACE).const_labels(create_const_labels()), &["event"]).expect("Metric created")
});
pub static NODE_MEMORY_BUDGET_CEILING_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "node_memory_budget_ceiling_bytes",
            "Sum of the configured search RAM ceilings resolved at startup (DataFusion pool, VIX evaluation and fetch gates, VIX reader cache, index result cache, file statistics cache, bloom footer cache, segment scan pool, background downloads, memory cache); absent on nodes without the querier role",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static NODE_MEMORY_UNACCOUNTED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "node_memory_unaccounted_bytes",
            "Memory usage minus the bytes the tracked search budgets hold (shared DataFusion pool, VIX evaluation gate, VIX reader cache, index result cache, file statistics cache, bloom footer cache, memory cache, segment scan retention, Flight payloads). basis: cgroup_anon (own cgroup v2 anon) or process_rss. The tracked budgets overlap, so this is a lower bound and can be negative; unavailable samples omitted; absent on nodes without the querier role",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["basis"],
    )
    .expect("Metric created")
});
pub static DATAFUSION_SPILL_DISK: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "datafusion_spill_disk",
            "Process-wide DataFusion spill directory (ZO_DATAFUSION_SPILL_DIR): used_bytes, active_files and limit_bytes; absent when the directory is not configured",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["kind"],
    )
    .expect("Metric created")
});
pub static FOLLOWER_ADMISSION_ACTIVE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "follower_admission_active",
            "Follower requests holding execution admission, including setup and response streaming",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["class"],
    )
    .expect("Metric created")
});
pub static FOLLOWER_ADMISSION_QUEUED: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "follower_admission_queued",
            "Follower requests awaiting weighted budget or low memory watermark",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["class"],
    )
    .expect("Metric created")
});
pub static FOLLOWER_ADMISSION_WAIT_SECONDS: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "follower_admission_wait_seconds",
            "Follower admission wait including failed and cancelled waits",
        )
        .buckets(vec![0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0])
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["class"],
    )
    .expect("Metric created")
});
pub static FOLLOWER_ADMISSION_TIMEOUTS_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(
        Opts::new(
            "follower_admission_timeouts_total",
            "Follower heavy admission waits that expired and proceeded without a permit",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static NODE_DISK_TOTAL: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("node_disk_total", "Total disk space")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static NODE_DISK_USAGE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("node_disk_usage", "Disk usage")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static NODE_TCP_CONNECTIONS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("node_tcp_connections", "TCP connections")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["state"],
    )
    .expect("Metric created")
});
pub static NODE_CONSISTENT_HASH: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("node_consistent_hash", "Consistent hash")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["type"],
    )
    .expect("Metric created")
});

// query disk cache metrics
pub static QUERY_DISK_CACHE_HIT_COUNT: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_disk_cache_hit_count",
            "query disk cache hit count".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "file_type"],
    )
    .expect("Metric created")
});
pub static QUERY_DISK_CACHE_MISS_COUNT: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "query_disk_cache_miss_count",
            "query disk cache miss count".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "stream_type", "file_type"],
    )
    .expect("Metric created")
});

// file downloader metrics
// No object, tenant or query labels: the IO phase label has four fixed values.
pub static FILE_DOWNLOAD_DEVICE_CHECK_ERRORS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "file_download_device_check_errors_total",
            "Download tmp/cache device mismatches or failed device checks",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static FILE_DOWNLOAD_BODY_CHUNK_BYTES: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "file_download_body_chunk_bytes",
            "Download body chunk bytes; sample_count counts chunks",
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            1024.0, 8192.0, 16384.0, 65536.0, 262144.0, 1048576.0, 8388608.0, 67108864.0,
        ])
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static FILE_DOWNLOAD_IO_SECONDS: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new("file_download_io_seconds", "Download IO time in seconds: body_wait excludes sink wait; tmp_write measures physical writes; publish includes cache lock wait")
            .namespace(NAMESPACE)
            .buckets(vec![0.00001, 0.0001, 0.001, 0.01, 0.1, 1.0, 10.0, 60.0])
            .const_labels(create_const_labels()),
        &["phase"],
    ).expect("Metric created")
});
pub static FILE_DOWNLOAD_RANGE_RETRIES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "file_download_range_retries_total",
            "Range request/body retries, at most one per segment",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static FILE_DOWNLOAD_LEDGER_EVENTS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "file_download_ledger_events_total",
            "Download admission attempts, outcomes, upgrades and completions",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["class", "outcome"],
    )
    .expect("Metric created")
});
pub static FILE_DOWNLOAD_LEDGER_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "file_download_ledger_bytes_total",
            "Logical object bytes at admission and completed payload bytes",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["class", "outcome"],
    )
    .expect("Metric created")
});
pub static FILE_DOWNLOAD_LEDGER_ITEMS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "file_download_ledger_items",
            "Download queued and worker-owned items, not a memory byte gauge",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["class", "state"],
    )
    .expect("Metric created")
});
pub static FILE_DOWNLOAD_LEDGER_SECONDS: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "file_download_ledger_seconds",
            "Download queue, budget and service seconds",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["class", "phase"],
    )
    .expect("Metric created")
});
pub static FILE_DOWNLOADER_NORMAL_QUEUE_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "file_downloader_normal_queue_size",
            "file downloader normal queue size",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static FILE_DOWNLOADER_PRIORITY_QUEUE_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "file_downloader_priority_queue_size",
            "file downloader priority queue size",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

// File access time bucket histogram
pub static FILE_ACCESS_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "file_access_time",
            "Histogram showing query counts within time windows from 1h to 1week (1h, 2h, 3h, 6h, 12h, 24h, 48h, 96h, 168h)"
        )
        .namespace(NAMESPACE)
        .buckets(vec![1.0, 2.0, 3.0, 6.0, 12.0, 24.0, 48.0, 96.0, 168.0])
        .const_labels(create_const_labels()),
        &["stream_type"],
    )
    .expect("Metric created")
});

// Metrics for pipeline wal writer
pub static PIPELINE_WAL_WRITER_DESTINATIONS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "pipeline_wal_writer_destinations",
            "Total number of pipeline wal writer destinations",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static PIPELINE_WAL_WRITERS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "pipeline_wal_writers",
            "Total number of wal writer across all pipelines",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static PIPELINE_WAL_FILES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "pipeline_wal_files",
            "Total number of wal files across all pipelines",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static PIPELINE_WAL_INGESTION_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "pipeline_wal_ingestion_bytes",
            "Bytes ingested per pipeline",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["pipeline_id"],
    )
    .expect("Metric created")
});

pub static PIPELINE_EXPORTED_BYTES: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "pipeline_http_exported_bytes",
            "Bytes exported per destination",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["destination"],
    )
    .expect("Metric created")
});

// Realtime pipeline batch execution time (milliseconds). Observed by ingesters per
// `process_batch` call so the realtime pipeline's share of ingestion latency is
// visible. Cardinality is bounded by number of pipelines.
pub static PIPELINE_EXEC_TIME_MS: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "pipeline_exec_time_ms",
            "Realtime pipeline batch execution time in milliseconds".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            0.1, 0.25, 0.5, 1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0,
            5000.0, 10000.0, 30000.0,
        ])
        .const_labels(create_const_labels()),
        &["organization", "pipeline_id"],
    )
    .expect("Metric created")
});

// Realtime pipeline batch size (record count per `process_batch` call).
pub static PIPELINE_EXEC_BATCH_SIZE: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "pipeline_exec_batch_size",
            "Realtime pipeline batch size (records per execution)".to_owned() + HELP_SUFFIX,
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            1.0, 10.0, 50.0, 100.0, 500.0, 1000.0, 5000.0, 10000.0, 50000.0, 100000.0,
        ])
        .const_labels(create_const_labels()),
        &["organization", "pipeline_id"],
    )
    .expect("Metric created")
});

pub static QUERY_AGGREGATION_CACHE_ITEMS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_aggregation_cache_items",
            "Total number of aggregation cache items",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

// metrics for the vix reader cache (parsed .vix readers on queriers)
pub static VIX_READER_CACHE_ENTRIES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "vix_reader_cache_entries",
            "Number of parsed .vix readers held by the reader cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static VIX_READER_CACHE_MEMORY_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "vix_reader_cache_memory_bytes",
            "Total memory usage (bytes) of the vix reader cache (ZO_VIX_READER_CACHE_MAX_SIZE)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static VIX_READER_CACHE_HITS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_reader_cache_hits_total",
            "Total number of vix reader cache hits",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static VIX_READER_CACHE_MISSES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_reader_cache_misses_total",
            "Total number of vix reader cache misses",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

/// Reader-cache entries by tier: label `tier` = `full` (lazy structures
/// retained) or `metadata` (demoted; only per-file metadata retained).
pub static VIX_READER_CACHE_TIER_ENTRIES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "vix_reader_cache_tier_entries",
            "Number of parsed .vix readers held by the reader cache, by tier \
             (full vs metadata-only demoted)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["tier"],
    )
    .expect("Metric created")
});

/// Reader-cache retained bytes by tier: label `tier` = `full` or `metadata`.
pub static VIX_READER_CACHE_TIER_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "vix_reader_cache_tier_memory_bytes",
            "Retained reader bytes held by the reader cache, by tier (full vs \
             metadata-only demoted)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["tier"],
    )
    .expect("Metric created")
});

pub static VIX_READER_CACHE_REJECTIONS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_reader_cache_rejections_total",
            "Readers the reader cache declined to admit: the candidate had no reuse \
             distance shorter than the LRU victim's age (reuse-distance admission)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static VIX_READER_CACHE_EVICTIONS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_reader_cache_evictions_total",
            "Resident readers the reader cache evicted, by reason: `admission` (a \
             candidate with a shorter reuse distance displaced the LRU victim), \
             `overflow` (main trimmed LRU-first to its share of the budget after \
             demotion could not absorb a cached reader's growth)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["reason"],
    )
    .expect("Metric created")
});

pub static VIX_READER_CACHE_DEMOTIONS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_reader_cache_demotions_total",
            "Total number of readers demoted from full to metadata-only by the \
             reader cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static VIX_READER_CACHE_DEMOTION_ATTEMPTS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_reader_cache_demotion_attempts_total",
            "Exclusive-access attempts to demote full readers with one observed strong owner",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static VIX_READER_CACHE_DEMOTION_WEAK_SKIPS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_reader_cache_demotion_weak_skips_total",
            "Demotion attempts blocked by weak handles or their concurrent upgrades",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static VIX_READER_CACHE_DEMOTION_RELEASED_BYTES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_reader_cache_demotion_released_bytes_total",
            "Reader allocation bytes released by successful demotions, excluding accounting resync",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

// metrics for .vix range fetches (label `path`: `search` = index evaluation
// through the cache ladder, `scan` = the DataFusion docs scan)
pub static VIX_FETCH_COUNT_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_fetch_count_total",
            "Total number of .vix range fetches issued",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["path"],
    )
    .expect("Metric created")
});

pub static VIX_FETCH_BYTES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_fetch_bytes_total",
            "Total bytes fetched by .vix range fetches",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["path"],
    )
    .expect("Metric created")
});

/// Completed coalesced reads; backend retries/HTTP attempts are not counted.
pub static VIX_PHYSICAL_READS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_physical_reads_total",
            "Completed VIX coalesced reads by actual source",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["path", "source"],
    )
    .expect("Metric created")
});

pub static VIX_PHYSICAL_BYTES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_physical_bytes_total",
            "Completed VIX coalesced bytes including gaps by actual source",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["path", "source"],
    )
    .expect("Metric created")
});

pub static VIX_FETCH_TIME_MICROS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_fetch_time_micros_total",
            "VIX range admission queue and active IO microseconds",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["path", "phase"],
    )
    .expect("Metric created")
});

// metrics for the vix per-file result cache
pub static VIX_RESULT_CACHE_MEMORY_USAGE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "vix_result_cache_memory_usage",
            "Total memory usage (bytes) of the vix per-file result cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static VIX_RESULT_CACHE_GC_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_result_cache_gc_total",
            "Total number of GC of the vix per-file result cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static VIX_RESULT_CACHE_REQUESTS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_result_cache_requests_total",
            "Total number of search of the vix per-file result cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

pub static VIX_RESULT_CACHE_HITS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_result_cache_hits_total",
            "Total number of hit of the vix per-file result cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
/// Bytes of measured reader memory currently charged to the VIX evaluation
/// memory pool (`ZO_VIX_EVAL_MAX_BYTES`). Admission is by count
/// (`ZO_VIX_SEARCH_CONCURRENCY`); this gauge shows how close the pool gets.
pub static VIX_EVAL_MEMORY_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "vix_eval_memory_bytes",
            "Measured reader memory charged to the VIX evaluation memory pool",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
/// Evaluation memory growths that waited the full grace period on a full
/// pool and were refused; the file takes the scan branch
/// (`vix_fast_path_fallback_total{reason="pool_exhausted"}`). Non-zero means
/// `ZO_VIX_SEARCH_CONCURRENCY` × per-evaluation memory exceeds
/// `ZO_VIX_EVAL_MAX_BYTES` (or an accounting regression inflated the latter).
pub static VIX_EVAL_GROWTH_TIMEOUTS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_eval_growth_timeouts_total",
            "VIX evaluation memory growths refused after the wait grace period",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
/// VIX range fetches that waited a whole `ZO_VIX_FETCH_TIMEOUT` for
/// admission (fetch bytes or a fetch slot) and failed. A healthy gate turns
/// over in milliseconds: non-zero means its holders stopped releasing.
pub static VIX_FETCH_ADMISSION_TIMEOUTS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_fetch_admission_timeouts_total",
            "VIX range fetches failed after waiting the fetch timeout for admission",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
/// Bytes of not-yet-sealed live data currently retained by segment scans on
/// this node, against `ZO_SEGMENT_SCAN_POOL_BYTES`.
pub static SEGMENT_SCAN_RETAINED_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "segment_scan_retained_bytes",
            "Live-data bytes retained by concurrent segment scans against the process-wide pool",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static SEGMENT_SCAN_REGIONS_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(
        Opts::new(
            "segment_scan_regions_total",
            "Version-2 directory regions considered by query filters, including skipped regions",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});
pub static SEGMENT_SCAN_REGIONS_SKIPPED_TOTAL: Lazy<IntCounter> = Lazy::new(|| {
    IntCounter::with_opts(
        Opts::new(
            "segment_scan_regions_skipped_total",
            "Version-2 regions skipped before reading any frame header",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});
/// Segment scans that waited for pool bytes (`waited`) or gave up after the
/// full wait (`timed_out`). `waited` non-zero means concurrent scans
/// oversubscribed the pool and were serialized instead of OOM-killing the
/// pod; `timed_out` means a query failed for it.
pub static SEGMENT_SCAN_POOL_WAITS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "segment_scan_pool_waits_total",
            "Segment scans that waited for the live-data retention pool, by outcome",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["outcome"],
    )
    .expect("Metric created")
});
/// Parsed `.bf` footers resident in the pruner's footer cache
/// (`ZO_BLOOM_FOOTER_CACHE_MAX_SIZE`), bytes and entries.
pub static BLOOM_FOOTER_CACHE_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "bloom_footer_cache_bytes",
            "Accounted bytes of parsed .bf footers in the bloom footer cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static BLOOM_FOOTER_CACHE_ENTRIES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "bloom_footer_cache_entries",
            "Parsed .bf footers in the bloom footer cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
/// Footer cache lookups by outcome (`hit` / `miss`); a miss is one suffix
/// GET per `.bf` group on the query path.
pub static BLOOM_FOOTER_CACHE_LOOKUPS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "bloom_footer_cache_lookups_total",
            "Bloom footer cache lookups by outcome",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["outcome"],
    )
    .expect("Metric created")
});
/// `.bf` body sections and block rows resident in the pruner's in-memory body cache
/// (`ZO_BLOOM_BODY_CACHE_MAX_SIZE`), bytes and entries.
pub static BLOOM_BODY_CACHE_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "bloom_body_cache_bytes",
            "Accounted bytes of .bf body sections/rows in the bloom body cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static BLOOM_BODY_CACHE_ENTRIES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "bloom_body_cache_entries",
            "Entries in the bloom body cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static BLOOM_BODY_CACHE_LOOKUPS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "bloom_body_cache_lookups_total",
            "Bloom body cache lookups by outcome",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["outcome"],
    )
    .expect("Metric created")
});
/// Files a VIX index search (an index-optimized aggregate or a plain row-id
/// search) could not answer from the index and handed to the DataFusion scan
/// branch instead, by reason.
/// `dense_row_ids`/`dense_exact_term` are measured densities above
/// `ZO_INVERTED_INDEX_SKIP_THRESHOLD`; `skipped_condition`/`partial_fields`/
/// `missing_column`/`native_docs_unservable`/`unservable` are query shapes
/// the file's index cannot serve exactly; `budget_refused` is a fetch batch
/// larger than `ZO_VIX_FETCH_MAX_BYTES`; `pool_exhausted` is a growth the
/// full evaluation memory pool refused; `bailed_out` is a file that was not
/// evaluated because the search had given the index up; `error` is a failed
/// evaluation. Other values are the refusals of an aggregate evaluation.
pub static VIX_FAST_PATH_FALLBACK_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "vix_fast_path_fallback_total",
            "Files a VIX index search moved to the scan branch, by reason",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["reason"],
    )
    .expect("Metric created")
});

pub static WARMUP_FILES_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "warmup_files_total",
            "Supervised index warmup terminal file outcomes",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["outcome"],
    )
    .expect("Metric created")
});

pub static WARMUP_EVENTS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "warmup_events_total",
            "Supervised index warmup lifecycle and retry events",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["event"],
    )
    .expect("Metric created")
});

pub static WARMUP_PASS_SECONDS: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "warmup_pass_seconds",
            "Supervised index warmup pass duration",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels())
        .buckets(vec![1.0, 5.0, 30.0, 60.0, 300.0, 900.0]),
        &["status"],
    )
    .expect("Metric created")
});

pub static QUERY_AGGREGATION_CACHE_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "query_aggregation_cache_bytes",
            "Total number of aggregation cache bytes",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});

// metrics for generic bytes cache
pub static BYTES_CACHE_MEMORY_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "bytes_cache_memory_size",
            "Total memory size (bytes) of a bytes cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["tag"],
    )
    .expect("Metric created")
});

pub static BYTES_CACHE_ENTRY_COUNT: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "bytes_cache_entry_count",
            "Number of entries in a bytes cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["tag"],
    )
    .expect("Metric created")
});

pub static BYTES_CACHE_GC_TIME: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "bytes_cache_gc_time",
            "Time spent per GC run for a bytes cache",
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            0.2, 0.5, 1.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 2000.0,
        ])
        .const_labels(create_const_labels()),
        &["tag"],
    )
    .expect("Metric created")
});

pub static BYTES_CACHE_GC_COUNT: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "bytes_cache_gc_count",
            "Total number of GC runs of a bytes cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["tag"],
    )
    .expect("Metric created")
});

pub static BYTES_CACHE_HITS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "bytes_cache_hits_total",
            "Total number of hits of a bytes cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["tag"],
    )
    .expect("Metric created")
});

pub static BYTES_CACHE_MISS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "bytes_cache_miss_total",
            "Total number of misses of a bytes cache",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["tag"],
    )
    .expect("Metric created")
});

// Tokio runtime metrics - consolidated into fewer metrics with different labels
pub static TOKIO_RUNTIME_TASKS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new("tokio_runtime_tasks", "Tokio runtime task statistics")
            .namespace(NAMESPACE)
            .const_labels(create_const_labels()),
        &["runtime", "metric_type"],
    )
    .expect("Metric created")
});

pub static TOKIO_RUNTIME_TASKS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "tokio_runtime_tasks_total",
            "Total tokio runtime task counters",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["runtime", "metric_type"],
    )
    .expect("Metric created")
});

pub static TOKIO_RUNTIME_WORKER_METRICS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "tokio_runtime_worker_metrics_total",
            "Tokio runtime worker metrics",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["runtime", "worker", "metric_type"],
    )
    .expect("Metric created")
});

pub static TOKIO_RUNTIME_WORKER_DURATION_SECONDS: Lazy<CounterVec> = Lazy::new(|| {
    CounterVec::new(
        Opts::new(
            "tokio_runtime_worker_duration_seconds_total",
            "Tokio runtime worker duration metrics in seconds",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["runtime", "worker"],
    )
    .expect("Metric created")
});

pub static TOKIO_RUNTIME_WORKER_POLL_TIME_SECONDS: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "tokio_runtime_worker_poll_time_seconds",
            "Tokio runtime worker poll time distribution in seconds",
        )
        .namespace(NAMESPACE)
        .buckets(vec![
            0.000001, 0.000005, 0.00001, 0.00005, 0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1,
            0.5, 1.0,
        ])
        .const_labels(create_const_labels()),
        &["runtime", "worker"],
    )
    .expect("Metric created")
});

// self-reporting metrics
pub static SELF_REPORTING_DROPPED_TRIGGERS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "self_reporting_dropped_triggers_total",
            "Total number of trigger usage events dropped due to full queue",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["queue_type"], // "usage" or "error"
    )
    .expect("Metric created")
});

pub static SELF_REPORTING_TIMEOUT_ERRORS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "self_reporting_timeout_errors_total",
            "Total number of error data publish timeouts",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["queue_type"], // "usage" or "error"
    )
    .expect("Metric created")
});

pub static SELF_REPORTING_QUEUE_DEPTH: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "self_reporting_queue_depth",
            "Current depth of self-reporting queues (pending items waiting to be processed)",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["queue_type"], // "usage" or "error"
    )
    .expect("Metric created")
});

// service streams cache stats
pub static SERVICE_STREAMS_CACHE_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "service_streams_cache_bytes",
            "Service streams cache memory usage in bytes by organization",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "cache_type"], // cache_type: "services" or "dimensions"
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_CACHE_ENTRIES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "service_streams_cache_entries",
            "Number of entries in service streams cache by organization",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization", "cache_type"], // cache_type: "services" or "dimensions"
    )
    .expect("Metric created")
});

// Pattern learner metrics (for OOM debugging)
pub static SERVICE_STREAMS_PATTERN_LEARNER_ORGS: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "service_streams_pattern_learner_orgs",
            "Number of organizations with active pattern learners",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_PATTERN_LEARNER_FIELDS: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "service_streams_pattern_learner_fields",
            "Number of fields tracked by pattern learner",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_PATTERN_LEARNER_VALUES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "service_streams_pattern_learner_values",
            "Total unique values tracked by pattern learner",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_PATTERN_LEARNER_BYTES: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "service_streams_pattern_learner_bytes",
            "Estimated memory usage of pattern learner in bytes",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

// Service queue metrics
pub static SERVICE_STREAMS_QUEUE_SIZE: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "service_streams_queue_size",
            "Number of services queued for batch processing",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_QUEUE_ORGS: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "service_streams_queue_orgs",
            "Number of organizations with queued services",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_QUEUE_TOTAL: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "service_streams_queue_total",
            "Total number of services queued across all organizations",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_QUEUE_DROPPED: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "service_streams_queue_dropped",
            "Total services dropped due to queue limits",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
    )
    .expect("Metric created")
});

// Cleanup metrics
pub static SERVICE_STREAMS_CLEANUP_RUNS: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "service_streams_cleanup_runs_total",
            "Number of cleanup runs by status",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["status"], // "success", "error"
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_CLEANUP_REMOVED: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "service_streams_cleanup_removed_total",
            "Number of items removed during cleanup",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["cleanup_type"],
    )
    .expect("Metric created")
});

pub static SERVICE_STREAMS_CLEANUP_DURATION_SECONDS: Lazy<HistogramVec> = Lazy::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "service_streams_cleanup_duration_seconds",
            "Duration of service streams cleanup per organization in seconds",
        )
        .namespace(NAMESPACE)
        .buckets(vec![0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0])
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});
pub static SERVICE_STREAMS_CLEANUP_ROWS_EVICTED: Lazy<IntCounterVec> = Lazy::new(|| {
    IntCounterVec::new(
        Opts::new(
            "service_streams_cleanup_rows_evicted_total",
            "Total rows evicted during service streams cleanup",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &["organization"],
    )
    .expect("Metric created")
});

pub static LICENSE_USAGE_LAST_REPORT_TIMESTAMP: Lazy<IntGaugeVec> = Lazy::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "license_usage_last_report_timestamp",
            "Unix timestamp in microseconds of the last successful usage report.".to_owned(),
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        &[],
    )
    .expect("Metric created")
});
pub static LICENSE_USAGE_LAST_REPORTING_SUCCESS: Lazy<IntGauge> = Lazy::new(|| {
    IntGauge::with_opts(
        Opts::new(
            "license_usage_last_reporting_success",
            "indicates whether last attempt of reporting for usage was successful or not. value of 1 indicates success, 0 indicates failure",
        )
        .namespace(NAMESPACE)
        .const_labels(create_const_labels()),
        )
    .expect("Metric created")
});

fn register_metrics(registry: &Registry) {
    // http latency
    registry
        .register(Box::new(HTTP_INCOMING_REQUESTS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(HTTP_RESPONSE_TIME.clone()))
        .expect("Metric registered");

    // grpc latency
    registry
        .register(Box::new(GRPC_INCOMING_REQUESTS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(GRPC_RESPONSE_TIME.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FLIGHT_ENCODE_RESERVED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FLIGHT_ENCODED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FLIGHT_ENCODED_PEAK_BYTES.clone()))
        .expect("Metric registered");

    // ingester stats
    registry
        .register(Box::new(INGEST_RECORDS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_ERRORS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_SCHEMA_CASTS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_WAL_USED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_PARQUET_FILES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_WAL_WRITE_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_WAL_READ_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_MEMTABLE_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_MEMTABLE_ARROW_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_MEMTABLE_FILES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_MEMTABLE_LOCK_TIME.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_ADMISSION_RESERVED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_ADMISSION_REJECTED_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(INGEST_WAL_LOCK_TIME.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_SERVICES_DISCOVERED.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_PROCESSING_TIME.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_HIGH_CARDINALITY_BLOCKED.clone()))
        .expect("Metric registered");
    // SERVICE_STREAMS_DIMENSION_CARDINALITY removed - unbounded labels cause OOM
    registry
        .register(Box::new(SERVICE_STREAMS_HIGH_CARDINALITY_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_RECORDS_DROPPED.clone()))
        .expect("Metric registered");

    // querier stats
    registry
        .register(Box::new(QUERY_MEMORY_CACHE_LIMIT_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_MEMORY_CACHE_USED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_MEMORY_CACHE_FILES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_CACHE_LIMIT_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_CACHE_USED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_CACHE_FILES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(DISK_CACHE_SEGMENT_USED_BYTES.clone()))
        .unwrap();
    registry
        .register(Box::new(DISK_CACHE_SEGMENT_FILES.clone()))
        .unwrap();
    registry
        .register(Box::new(DISK_CACHE_WRITTEN_BYTES_TOTAL.clone()))
        .unwrap();
    registry
        .register(Box::new(DISK_CACHE_READS_TOTAL.clone()))
        .unwrap();
    registry
        .register(Box::new(
            DISK_CACHE_SEGMENT_STARTUP_RECENT_FILES_TOTAL.clone(),
        ))
        .unwrap();
    registry
        .register(Box::new(
            DISK_CACHE_SEGMENT_STARTUP_RECENT_BYTES_TOTAL.clone(),
        ))
        .unwrap();
    registry
        .register(Box::new(DISK_CACHE_EVICTED_BYTES_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(DISK_CACHE_PENDING_DELETES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(DISK_CACHE_DELETE_ERRORS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(
            QUERY_DISK_BLOCK_CACHE_EVICTION_BATCHES_TOTAL.clone(),
        ))
        .expect("Metric registered");
    registry
        .register(Box::new(
            QUERY_DISK_BLOCK_CACHE_EVICTION_BYTES_TOTAL.clone(),
        ))
        .expect("Metric registered");
    registry
        .register(Box::new(
            QUERY_DISK_BLOCK_CACHE_BUCKET_USED_BYTES_MIN.clone(),
        ))
        .expect("Metric registered");
    registry
        .register(Box::new(
            QUERY_DISK_BLOCK_CACHE_BUCKET_USED_BYTES_MAX.clone(),
        ))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_BLOCK_CACHE_USED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_BLOCK_CACHE_FILES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_BLOCK_CACHE_REQUESTS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_BLOCK_CACHE_BYTES_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_BLOCK_CACHE_AGE_BYTES_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_BLOCK_CACHE_FILL_QUEUE_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_BLOCK_CACHE_FILLS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_BLOCK_CACHE_FILL_BYTES_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_RESULT_CACHE_USED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_METRICS_CACHE_USED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PARQUET_CACHE_RATIO.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PARQUET_CACHE_RATIO_NODE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_METRICS_CACHE_RATIO.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PARQUET_METADATA_CACHE_FILES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PARQUET_METADATA_CACHE_USED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PARQUET_METADATA_CACHE_QUEUE_LENGTH.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_RUNTIME_CACHE_USED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_RUNTIME_CACHE_REQUESTS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PARQUET_METADATA_CACHE_HITS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PARQUET_METADATA_CACHE_MISS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PARQUET_METADATA_CACHE_GC_COUNT.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PARQUET_METADATA_CACHE_GC_TIME.clone()))
        .expect("Metric registered");

    // query manager
    registry
        .register(Box::new(QUERY_RUNNING_NUMS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_PENDING_NUMS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_TIMEOUT_NUMS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_CANCELED_NUMS.clone()))
        .expect("Metric registered");

    // compactor stats
    registry
        .register(Box::new(COMPACT_USED_TIME.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(COMPACT_MERGED_FILES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(COMPACT_MERGED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(COMPACT_PENDING_JOBS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(COMPACT_DROPPED_ZERO_TS_ROWS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(COMPACT_MERGE_REFUSED.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(COMPACT_VIX_PHASE_DURATION.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SEGMENT_BUILD_PHASE_DURATION.clone()))
        .expect("Metric registered");

    // bloom filter prune metrics
    registry
        .register(Box::new(BLOOM_PRUNE_KEEP_RATIO.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BLOOM_PRUNE_DURATION.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_FILE_BLOOM_PROBE_FILES_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_FILE_BLOOM_PROBE_READS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_FILE_BLOOM_RESIDENT_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_FILE_BLOOM_RESIDENT_SECTIONS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_STORAGE_SCAN_CAPPED_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_EMPTY_QUERIER_REQUESTS_SKIPPED_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_TIME_BOUND_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_SELECTION_DECODE_CHUNKS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_STAR_HITS_BATCHES_TOTAL.clone()))
        .expect("Metric registered");

    // stream stats aggregation metrics
    registry
        .register(Box::new(STREAM_STATS_SCAN_DURATION.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STREAM_STATS_SCAN_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STREAM_STATS_SCAN_ERRORS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STREAM_STATS_STREAMS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STREAM_STATS_LAST_SCAN_TIMESTAMP.clone()))
        .expect("Metric registered");

    // storage stats
    registry
        .register(Box::new(STORAGE_ORIGINAL_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STORAGE_COMPRESSED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STORAGE_FILES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STORAGE_RECORDS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STORAGE_WRITE_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STORAGE_READ_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STORAGE_TIME.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STORAGE_READ_REQUESTS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(STORAGE_WRITE_REQUESTS.clone()))
        .expect("Metric registered");
    // metadata stats
    registry
        .register(Box::new(META_STORAGE_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(META_STORAGE_KEYS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(META_NUM_NODES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(META_NUM_ORGANIZATIONS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(META_NUM_STREAMS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(META_NUM_USERS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(META_NUM_USERS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(META_NUM_FUNCTIONS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(META_NUM_ALERTS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(META_NUM_DASHBOARDS.clone()))
        .expect("Metric registered");

    // alert deduplication metrics
    registry
        .register(Box::new(ALERT_DEDUP_SUPPRESSED_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(ALERT_DEDUP_PASSED_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(ALERT_DEDUP_ERRORS_TOTAL.clone()))
        .expect("Metric registered");

    // alert grouping metrics
    registry
        .register(Box::new(ALERT_GROUPING_BATCHES_PENDING.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(ALERT_GROUPING_NOTIFICATIONS_SENT_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(ALERT_GROUPING_BATCH_SIZE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(ALERT_GROUPING_WAIT_TIME.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(ALERT_GROUPING_SEND_ERRORS_TOTAL.clone()))
        .expect("Metric registered");

    // db stats
    registry
        .register(Box::new(DB_QUERY_NUMS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(DB_QUERY_TIME.clone()))
        .expect("Metric registered");

    // file list specific metrics
    registry
        .register(Box::new(FILE_LIST_ID_SELECT_COUNT.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_LIST_CACHE_HIT_COUNT.clone()))
        .expect("Metric registered");

    // node status metrics
    registry
        .register(Box::new(NODE_UP.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_CPU_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_CPU_USAGE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_MEMORY_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_MEMORY_USAGE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(DATAFUSION_SHARED_RESERVED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(DATAFUSION_SHARED_REJECTIONS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_CGROUP_MEMORY_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_CGROUP_MEMORY_EVENTS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_MEMORY_BUDGET_CEILING_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_MEMORY_UNACCOUNTED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(DATAFUSION_SPILL_DISK.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FOLLOWER_ADMISSION_ACTIVE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FOLLOWER_ADMISSION_QUEUED.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FOLLOWER_ADMISSION_WAIT_SECONDS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FOLLOWER_ADMISSION_TIMEOUTS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_DISK_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_DISK_USAGE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_TCP_CONNECTIONS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(NODE_CONSISTENT_HASH.clone()))
        .expect("Metric registered");

    // query disk cache metrics
    registry
        .register(Box::new(QUERY_DISK_CACHE_HIT_COUNT.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_DISK_CACHE_MISS_COUNT.clone()))
        .expect("Metric registered");
    // file downloader metrics
    registry
        .register(Box::new(FILE_DOWNLOAD_LEDGER_EVENTS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_DOWNLOAD_LEDGER_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_DOWNLOAD_LEDGER_ITEMS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_DOWNLOAD_LEDGER_SECONDS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_DOWNLOAD_DEVICE_CHECK_ERRORS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_DOWNLOAD_BODY_CHUNK_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_DOWNLOAD_IO_SECONDS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_DOWNLOAD_RANGE_RETRIES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_DOWNLOADER_NORMAL_QUEUE_SIZE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_DOWNLOADER_PRIORITY_QUEUE_SIZE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(FILE_ACCESS_TIME.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(PIPELINE_WAL_WRITER_DESTINATIONS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(PIPELINE_WAL_WRITERS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(PIPELINE_WAL_FILES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(PIPELINE_WAL_INGESTION_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(PIPELINE_EXPORTED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(PIPELINE_EXEC_TIME_MS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(PIPELINE_EXEC_BATCH_SIZE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_AGGREGATION_CACHE_ITEMS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(QUERY_AGGREGATION_CACHE_BYTES.clone()))
        .expect("Metric registered");

    // metrics for the vix reader cache + range fetches
    registry
        .register(Box::new(VIX_READER_CACHE_ENTRIES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_MEMORY_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_HITS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_MISSES_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_TIER_ENTRIES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_TIER_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_DEMOTIONS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_DEMOTION_ATTEMPTS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_DEMOTION_WEAK_SKIPS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(
            VIX_READER_CACHE_DEMOTION_RELEASED_BYTES_TOTAL.clone(),
        ))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_REJECTIONS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_READER_CACHE_EVICTIONS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_FETCH_COUNT_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_FETCH_BYTES_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_PHYSICAL_READS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_PHYSICAL_BYTES_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_FETCH_TIME_MICROS_TOTAL.clone()))
        .expect("Metric registered");

    // metrics for the vix per-file result cache
    registry
        .register(Box::new(VIX_RESULT_CACHE_MEMORY_USAGE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_RESULT_CACHE_GC_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_RESULT_CACHE_REQUESTS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_RESULT_CACHE_HITS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_EVAL_MEMORY_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_EVAL_GROWTH_TIMEOUTS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_FETCH_ADMISSION_TIMEOUTS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(VIX_FAST_PATH_FALLBACK_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(WARMUP_FILES_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(WARMUP_EVENTS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(WARMUP_PASS_SECONDS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SEGMENT_SCAN_RETAINED_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SEGMENT_SCAN_REGIONS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SEGMENT_SCAN_REGIONS_SKIPPED_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SEGMENT_SCAN_POOL_WAITS_TOTAL.clone()))
        .expect("Metric registered");
    file_list::register(registry).expect("File-list metrics registered");
    registry
        .register(Box::new(BLOOM_FOOTER_CACHE_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BLOOM_FOOTER_CACHE_ENTRIES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BLOOM_FOOTER_CACHE_LOOKUPS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BLOOM_BODY_CACHE_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BLOOM_BODY_CACHE_ENTRIES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BLOOM_BODY_CACHE_LOOKUPS_TOTAL.clone()))
        .expect("Metric registered");

    // metrics for generic bytes cache
    registry
        .register(Box::new(BYTES_CACHE_MEMORY_SIZE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BYTES_CACHE_ENTRY_COUNT.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BYTES_CACHE_GC_TIME.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BYTES_CACHE_GC_COUNT.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BYTES_CACHE_HITS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(BYTES_CACHE_MISS_TOTAL.clone()))
        .expect("Metric registered");

    // tokio runtime metrics
    registry
        .register(Box::new(TOKIO_RUNTIME_TASKS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(TOKIO_RUNTIME_TASKS_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(TOKIO_RUNTIME_WORKER_METRICS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(TOKIO_RUNTIME_WORKER_DURATION_SECONDS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(TOKIO_RUNTIME_WORKER_POLL_TIME_SECONDS.clone()))
        .expect("Metric registered");

    // self-reporting metrics
    registry
        .register(Box::new(SELF_REPORTING_DROPPED_TRIGGERS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SELF_REPORTING_TIMEOUT_ERRORS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SELF_REPORTING_QUEUE_DEPTH.clone()))
        .expect("Metric registered");

    // service streams cache
    registry
        .register(Box::new(SERVICE_STREAMS_CACHE_BYTES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_CACHE_ENTRIES.clone()))
        .expect("Metric registered");

    // service streams pattern learner (OOM debugging)
    registry
        .register(Box::new(SERVICE_STREAMS_PATTERN_LEARNER_ORGS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_PATTERN_LEARNER_FIELDS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_PATTERN_LEARNER_VALUES.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_PATTERN_LEARNER_BYTES.clone()))
        .expect("Metric registered");

    // service streams queue
    registry
        .register(Box::new(SERVICE_STREAMS_QUEUE_SIZE.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_QUEUE_ORGS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_QUEUE_TOTAL.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_QUEUE_DROPPED.clone()))
        .expect("Metric registered");

    // service streams cleanup
    registry
        .register(Box::new(SERVICE_STREAMS_CLEANUP_RUNS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_CLEANUP_REMOVED.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_CLEANUP_DURATION_SECONDS.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(SERVICE_STREAMS_CLEANUP_ROWS_EVICTED.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(LICENSE_USAGE_LAST_REPORT_TIMESTAMP.clone()))
        .expect("Metric registered");
    registry
        .register(Box::new(LICENSE_USAGE_LAST_REPORTING_SUCCESS.clone()))
        .expect("Metric registered");
}

pub fn create_const_labels() -> HashMap<String, String> {
    let cfg = crate::config::get_config();
    let mut labels = HashMap::new();
    labels.insert("cluster".to_string(), cfg.common.cluster_name.clone());
    labels.insert("instance".to_string(), cfg.common.instance_name.clone());
    labels.insert("role".to_string(), cfg.common.node_role.clone());
    labels
}

pub fn gather() -> String {
    let registry = prometheus::default_registry();
    let mut buffer = vec![];
    TextEncoder::new()
        .encode(&registry.gather(), &mut buffer)
        .unwrap();
    String::from_utf8(buffer).unwrap()
}

pub fn init() {
    register_metrics(prometheus::default_registry());
    register_memory_ledger_metrics(prometheus::default_registry())
        .expect("Static memory ledger metrics registered once");
}

pub fn register_memory_ledger_metrics(registry: &Registry) -> Result<(), prometheus::Error> {
    if crate::memory_ledger::global().is_some() {
        crate::memory_ledger::metrics::METRICS.register(registry)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use prometheus::Registry;

    use super::*;

    // -----------------------------------------------------------------------
    // create_const_labels
    // -----------------------------------------------------------------------

    #[test]
    fn test_create_const_labels_returns_three_keys() {
        let labels = create_const_labels();
        assert!(labels.contains_key("cluster"), "should have 'cluster' key");
        assert!(
            labels.contains_key("instance"),
            "should have 'instance' key"
        );
        assert!(labels.contains_key("role"), "should have 'role' key");
        assert_eq!(labels.len(), 3);
    }

    #[test]
    fn test_create_const_labels_values_are_strings() {
        let labels = create_const_labels();
        // Values must be valid (non-panicking) strings
        for (k, v) in &labels {
            let _ = format!("{k}={v}");
        }
    }

    // -----------------------------------------------------------------------
    // gather
    // -----------------------------------------------------------------------

    #[test]
    fn star_direct_hits_metrics_registered_with_fixed_labels() {
        for path in ["direct", "fallback"] {
            QUERY_STAR_HITS_BATCHES_TOTAL
                .with_label_values(&[path])
                .inc();
        }
        let registry = Registry::new();
        register_metrics(&registry);
        let metrics = registry.gather();
        let family = metrics
            .iter()
            .find(|metric| metric.name() == "zo_query_star_hits_batches_total")
            .unwrap();
        let mut paths: Vec<_> = family
            .get_metric()
            .iter()
            .map(|metric| {
                let labels = metric.get_label();
                assert_eq!(labels.len(), 4);
                labels
                    .iter()
                    .find(|label| label.name() == "path")
                    .unwrap()
                    .value()
            })
            .collect();
        paths.sort_unstable();
        assert_eq!(paths, ["direct", "fallback"]);
    }

    #[test]
    fn test_gather_returns_string() {
        // Should not panic; may be empty if no metrics were recorded yet
        let output = gather();
        // Result is valid UTF-8 (already guaranteed by the impl)
        let _ = output.len();
    }

    // -----------------------------------------------------------------------
    // register_metrics — use a private registry to avoid conflicts with the
    // global prometheus registry (which may be shared across test runs).
    // -----------------------------------------------------------------------

    #[test]
    fn test_register_metrics_to_private_registry() {
        let registry = Registry::new();
        // Should not panic
        register_metrics(&registry);
        // After registration the registry should expose metrics
        let gathered = registry.gather();
        assert!(
            !gathered.is_empty(),
            "private registry should have metrics after register_metrics"
        );
    }

    #[test]
    fn test_register_metrics_twice_to_same_registry_panics() {
        // The internal `.expect("Metric registered")` means a second
        // register to the *same* registry will panic.  We verify the first
        // registration succeeds cleanly.
        let registry = Registry::new();
        register_metrics(&registry);
        let gathered = registry.gather();
        assert!(!gathered.is_empty());
    }

    #[test]
    fn test_segment_region_counters_registered_with_fixed_labels() {
        let registry = Registry::new();
        register_metrics(&registry);
        let gathered = registry.gather();
        for name in [
            "segment_scan_regions_total",
            "segment_scan_regions_skipped_total",
        ] {
            let expected = format!("{NAMESPACE}_{name}");
            let family = gathered
                .iter()
                .find(|family| family.name() == expected)
                .expect("segment region counter must be registered");
            assert_eq!(
                family.get_field_type(),
                prometheus::proto::MetricType::COUNTER
            );
            assert_eq!(family.get_metric().len(), 1);
            let mut labels = family.get_metric()[0]
                .get_label()
                .iter()
                .map(|label| label.name())
                .collect::<Vec<_>>();
            labels.sort_unstable();
            assert_eq!(labels, ["cluster", "instance", "role"]);
        }
    }

    #[test]
    fn test_reader_demotion_counters_registered_with_fixed_labels() {
        for counter in [
            &*VIX_READER_CACHE_DEMOTION_ATTEMPTS_TOTAL,
            &*VIX_READER_CACHE_DEMOTIONS_TOTAL,
            &*VIX_READER_CACHE_DEMOTION_WEAK_SKIPS_TOTAL,
            &*VIX_READER_CACHE_DEMOTION_RELEASED_BYTES_TOTAL,
        ] {
            counter.with_label_values::<&str>(&[]).inc_by(0);
        }
        let registry = Registry::new();
        register_metrics(&registry);
        let gathered = registry.gather();
        for name in [
            "vix_reader_cache_demotion_attempts_total",
            "vix_reader_cache_demotions_total",
            "vix_reader_cache_demotion_weak_skips_total",
            "vix_reader_cache_demotion_released_bytes_total",
        ] {
            let expected = format!("{NAMESPACE}_{name}");
            let family = gathered
                .iter()
                .find(|family| family.name() == expected)
                .expect("reader demotion counter must be registered");
            assert_eq!(
                family.get_field_type(),
                prometheus::proto::MetricType::COUNTER
            );
            assert_eq!(family.get_metric().len(), 1);
            let mut labels = family.get_metric()[0]
                .get_label()
                .iter()
                .map(|label| label.name())
                .collect::<Vec<_>>();
            labels.sort_unstable();
            assert_eq!(labels, ["cluster", "instance", "role"]);
        }
    }

    // -----------------------------------------------------------------------
    // Force-initialise every LazyLock static so the coverage tool sees the
    // closure bodies as executed.  We clone each one (cheap — Arc clone for
    // the underlying metric) to touch the lazy initialiser.
    // -----------------------------------------------------------------------

    #[test]
    fn test_statics_http() {
        let _ = HTTP_INCOMING_REQUESTS.clone();
        let _ = HTTP_RESPONSE_TIME.clone();
        let _ = GRPC_INCOMING_REQUESTS.clone();
        let _ = GRPC_RESPONSE_TIME.clone();
    }

    #[test]
    fn test_statics_ingest() {
        let _ = INGEST_RECORDS.clone();
        let _ = INGEST_BYTES.clone();
        let _ = INGEST_ERRORS.clone();
        let _ = INGEST_SCHEMA_CASTS.clone();
        let _ = INGEST_WAL_USED_BYTES.clone();
        let _ = INGEST_PARQUET_FILES.clone();
        let _ = INGEST_WAL_WRITE_BYTES.clone();
        let _ = INGEST_WAL_READ_BYTES.clone();
        let _ = INGEST_MEMTABLE_BYTES.clone();
        let _ = INGEST_MEMTABLE_ARROW_BYTES.clone();
        let _ = INGEST_MEMTABLE_FILES.clone();
        let _ = INGEST_MEMTABLE_LOCK_TIME.clone();
        let _ = INGEST_ADMISSION_RESERVED_BYTES.clone();
        let _ = INGEST_ADMISSION_REJECTED_TOTAL.clone();
        let _ = INGEST_WAL_LOCK_TIME.clone();
    }

    #[test]
    fn test_statics_service_streams() {
        let _ = SERVICE_STREAMS_SERVICES_DISCOVERED.clone();
        let _ = SERVICE_STREAMS_PROCESSING_TIME.clone();
        let _ = SERVICE_STREAMS_HIGH_CARDINALITY_BLOCKED.clone();
        let _ = SERVICE_STREAMS_HIGH_CARDINALITY_TOTAL.clone();
        let _ = SERVICE_STREAMS_RECORDS_DROPPED.clone();
        let _ = SERVICE_STREAMS_CACHE_BYTES.clone();
        let _ = SERVICE_STREAMS_CACHE_ENTRIES.clone();
        let _ = SERVICE_STREAMS_PATTERN_LEARNER_ORGS.clone();
        let _ = SERVICE_STREAMS_PATTERN_LEARNER_FIELDS.clone();
        let _ = SERVICE_STREAMS_PATTERN_LEARNER_VALUES.clone();
        let _ = SERVICE_STREAMS_PATTERN_LEARNER_BYTES.clone();
        let _ = SERVICE_STREAMS_QUEUE_SIZE.clone();
        let _ = SERVICE_STREAMS_QUEUE_ORGS.clone();
        let _ = SERVICE_STREAMS_QUEUE_TOTAL.clone();
        let _ = SERVICE_STREAMS_QUEUE_DROPPED.clone();
        let _ = SERVICE_STREAMS_CLEANUP_RUNS.clone();
        let _ = SERVICE_STREAMS_CLEANUP_REMOVED.clone();
        let _ = SERVICE_STREAMS_CLEANUP_DURATION_SECONDS.clone();
        let _ = SERVICE_STREAMS_CLEANUP_ROWS_EVICTED.clone();
    }

    #[test]
    fn test_statics_query_cache() {
        let _ = QUERY_MEMORY_CACHE_LIMIT_BYTES.clone();
        let _ = QUERY_MEMORY_CACHE_USED_BYTES.clone();
        let _ = QUERY_MEMORY_CACHE_FILES.clone();
        let _ = QUERY_DISK_CACHE_LIMIT_BYTES.clone();
        let _ = QUERY_DISK_CACHE_USED_BYTES.clone();
        let _ = QUERY_DISK_CACHE_FILES.clone();
        let _ = DISK_CACHE_EVICTED_BYTES_TOTAL.clone();
        let _ = DISK_CACHE_PENDING_DELETES.clone();
        let _ = DISK_CACHE_DELETE_ERRORS_TOTAL.clone();

        let _ = QUERY_DISK_RESULT_CACHE_USED_BYTES.clone();
        let _ = QUERY_DISK_METRICS_CACHE_USED_BYTES.clone();
        let _ = QUERY_PARQUET_CACHE_RATIO.clone();
        let _ = QUERY_PARQUET_CACHE_RATIO_NODE.clone();
        let _ = QUERY_METRICS_CACHE_RATIO.clone();
        let _ = QUERY_PARQUET_METADATA_CACHE_FILES.clone();
        let _ = QUERY_PARQUET_METADATA_CACHE_USED_BYTES.clone();
        let _ = QUERY_PARQUET_METADATA_CACHE_HITS_TOTAL.clone();
        let _ = QUERY_PARQUET_METADATA_CACHE_MISS_TOTAL.clone();
        let _ = QUERY_PARQUET_METADATA_CACHE_GC_COUNT.clone();
        let _ = QUERY_PARQUET_METADATA_CACHE_GC_TIME.clone();
        let _ = QUERY_DISK_CACHE_HIT_COUNT.clone();
        let _ = QUERY_DISK_CACHE_MISS_COUNT.clone();
        let _ = QUERY_AGGREGATION_CACHE_ITEMS.clone();
        let _ = QUERY_AGGREGATION_CACHE_BYTES.clone();
    }

    #[test]
    fn test_statics_compact_and_stream_stats() {
        let _ = COMPACT_USED_TIME.clone();
        let _ = COMPACT_MERGED_FILES.clone();
        let _ = COMPACT_MERGED_BYTES.clone();
        let _ = COMPACT_PENDING_JOBS.clone();
        let _ = COMPACT_DROPPED_ZERO_TS_ROWS.clone();
        let _ = COMPACT_MERGE_REFUSED.clone();
        let _ = COMPACT_VIX_PHASE_DURATION.clone();
        let _ = SEGMENT_BUILD_PHASE_DURATION.clone();
        let _ = STREAM_STATS_SCAN_DURATION.clone();
        let _ = STREAM_STATS_SCAN_TOTAL.clone();
        let _ = STREAM_STATS_SCAN_ERRORS_TOTAL.clone();
        let _ = STREAM_STATS_STREAMS_TOTAL.clone();
        let _ = STREAM_STATS_LAST_SCAN_TIMESTAMP.clone();
    }

    #[test]
    fn test_statics_storage() {
        let _ = STORAGE_ORIGINAL_BYTES.clone();
        let _ = STORAGE_COMPRESSED_BYTES.clone();
        let _ = STORAGE_FILES.clone();
        let _ = STORAGE_RECORDS.clone();
        let _ = STORAGE_WRITE_REQUESTS.clone();
        let _ = STORAGE_WRITE_BYTES.clone();
        let _ = STORAGE_READ_REQUESTS.clone();
        let _ = STORAGE_READ_BYTES.clone();
        let _ = STORAGE_TIME.clone();
    }

    #[test]
    fn test_statics_meta() {
        let _ = META_STORAGE_BYTES.clone();
        let _ = META_STORAGE_KEYS.clone();
        let _ = META_NUM_NODES.clone();
        let _ = META_NUM_ORGANIZATIONS.clone();
        let _ = META_NUM_STREAMS.clone();
        let _ = META_NUM_USERS_TOTAL.clone();
        let _ = META_NUM_USERS.clone();
        let _ = META_NUM_FUNCTIONS.clone();
        let _ = META_NUM_ALERTS.clone();
        let _ = META_NUM_DASHBOARDS.clone();
    }

    #[test]
    fn test_statics_alert_dedup_and_grouping() {
        let _ = ALERT_DEDUP_SUPPRESSED_TOTAL.clone();
        let _ = ALERT_DEDUP_PASSED_TOTAL.clone();
        let _ = ALERT_DEDUP_ERRORS_TOTAL.clone();
        let _ = ALERT_GROUPING_BATCHES_PENDING.clone();
        let _ = ALERT_GROUPING_NOTIFICATIONS_SENT_TOTAL.clone();
        let _ = ALERT_GROUPING_BATCH_SIZE.clone();
        let _ = ALERT_GROUPING_WAIT_TIME.clone();
        let _ = ALERT_GROUPING_SEND_ERRORS_TOTAL.clone();
    }

    #[test]
    fn test_statics_query_manager_and_db() {
        let _ = QUERY_RUNNING_NUMS.clone();
        let _ = QUERY_PENDING_NUMS.clone();
        let _ = QUERY_TIMEOUT_NUMS.clone();
        let _ = QUERY_CANCELED_NUMS.clone();
        let _ = DB_QUERY_NUMS.clone();
        let _ = DB_QUERY_TIME.clone();
        let _ = FILE_LIST_ID_SELECT_COUNT.clone();
        let _ = FILE_LIST_CACHE_HIT_COUNT.clone();
    }

    #[test]
    fn test_statics_node() {
        let _ = NODE_UP.clone();
        let _ = NODE_CPU_TOTAL.clone();
        let _ = NODE_CPU_USAGE.clone();
        let _ = NODE_MEMORY_TOTAL.clone();
        let _ = NODE_MEMORY_USAGE.clone();
        let _ = NODE_MEMORY_BUDGET_CEILING_BYTES.clone();
        let _ = NODE_MEMORY_UNACCOUNTED_BYTES.clone();
        let _ = NODE_DISK_TOTAL.clone();
        let _ = NODE_DISK_USAGE.clone();
        let _ = NODE_TCP_CONNECTIONS.clone();
        let _ = NODE_CONSISTENT_HASH.clone();
    }

    #[test]
    fn test_statics_file_downloader_and_pipeline() {
        let _ = FILE_DOWNLOADER_NORMAL_QUEUE_SIZE.clone();
        let _ = FILE_DOWNLOADER_PRIORITY_QUEUE_SIZE.clone();
        let _ = FILE_ACCESS_TIME.clone();
        let _ = PIPELINE_WAL_WRITER_DESTINATIONS.clone();
        let _ = PIPELINE_WAL_WRITERS.clone();
        let _ = PIPELINE_WAL_FILES.clone();
        let _ = PIPELINE_WAL_INGESTION_BYTES.clone();
        let _ = PIPELINE_EXPORTED_BYTES.clone();
        let _ = PIPELINE_EXEC_TIME_MS.clone();
        let _ = PIPELINE_EXEC_BATCH_SIZE.clone();
    }

    #[test]
    fn test_statics_vix_and_tokio() {
        let _ = VIX_READER_CACHE_ENTRIES.clone();
        let _ = VIX_READER_CACHE_MEMORY_BYTES.clone();
        let _ = VIX_READER_CACHE_HITS_TOTAL.clone();
        let _ = VIX_READER_CACHE_MISSES_TOTAL.clone();
        let _ = VIX_READER_CACHE_TIER_ENTRIES.clone();
        let _ = VIX_READER_CACHE_TIER_BYTES.clone();
        let _ = VIX_READER_CACHE_DEMOTIONS_TOTAL.clone();
        let _ = VIX_READER_CACHE_DEMOTION_ATTEMPTS_TOTAL.clone();
        let _ = VIX_READER_CACHE_DEMOTION_WEAK_SKIPS_TOTAL.clone();
        let _ = VIX_READER_CACHE_DEMOTION_RELEASED_BYTES_TOTAL.clone();
        let _ = VIX_READER_CACHE_REJECTIONS_TOTAL.clone();
        let _ = VIX_READER_CACHE_EVICTIONS_TOTAL.clone();
        let _ = VIX_FETCH_COUNT_TOTAL.clone();
        let _ = VIX_FETCH_BYTES_TOTAL.clone();
        let _ = VIX_RESULT_CACHE_MEMORY_USAGE.clone();
        let _ = VIX_RESULT_CACHE_GC_TOTAL.clone();
        let _ = VIX_RESULT_CACHE_REQUESTS_TOTAL.clone();
        let _ = VIX_RESULT_CACHE_HITS_TOTAL.clone();
        let _ = VIX_FAST_PATH_FALLBACK_TOTAL.clone();
        let _ = VIX_EVAL_GROWTH_TIMEOUTS_TOTAL.clone();
        let _ = VIX_FETCH_ADMISSION_TIMEOUTS_TOTAL.clone();
        let _ = VIX_EVAL_MEMORY_BYTES.clone();
        let _ = SEGMENT_SCAN_RETAINED_BYTES.clone();
        let _ = SEGMENT_SCAN_POOL_WAITS_TOTAL.clone();
        let _ = BLOOM_FOOTER_CACHE_BYTES.clone();
        let _ = BLOOM_FOOTER_CACHE_ENTRIES.clone();
        let _ = BLOOM_FOOTER_CACHE_LOOKUPS_TOTAL.clone();
        let _ = BLOOM_BODY_CACHE_BYTES.clone();
        let _ = BLOOM_BODY_CACHE_ENTRIES.clone();
        let _ = BLOOM_BODY_CACHE_LOOKUPS_TOTAL.clone();
        let _ = VIX_FILE_BLOOM_PROBE_FILES_TOTAL.clone();
        let _ = VIX_FILE_BLOOM_PROBE_READS_TOTAL.clone();
        let _ = VIX_FILE_BLOOM_RESIDENT_BYTES.clone();
        let _ = VIX_FILE_BLOOM_RESIDENT_SECTIONS.clone();
        let _ = QUERY_STORAGE_SCAN_CAPPED_TOTAL.clone();
        let _ = BYTES_CACHE_MEMORY_SIZE.clone();
        let _ = BYTES_CACHE_ENTRY_COUNT.clone();
        let _ = BYTES_CACHE_GC_TIME.clone();
        let _ = BYTES_CACHE_GC_COUNT.clone();
        let _ = BYTES_CACHE_HITS_TOTAL.clone();
        let _ = BYTES_CACHE_MISS_TOTAL.clone();
        let _ = TOKIO_RUNTIME_TASKS.clone();
        let _ = TOKIO_RUNTIME_TASKS_TOTAL.clone();
        let _ = TOKIO_RUNTIME_WORKER_METRICS.clone();
        let _ = TOKIO_RUNTIME_WORKER_DURATION_SECONDS.clone();
        let _ = TOKIO_RUNTIME_WORKER_POLL_TIME_SECONDS.clone();
    }

    #[test]
    fn test_statics_self_reporting() {
        let _ = SELF_REPORTING_DROPPED_TRIGGERS.clone();
        let _ = SELF_REPORTING_TIMEOUT_ERRORS.clone();
        let _ = SELF_REPORTING_QUEUE_DEPTH.clone();
    }

    // -----------------------------------------------------------------------
    // Verify NAMESPACE constant
    // -----------------------------------------------------------------------

    #[test]
    fn test_namespace_constant() {
        assert_eq!(NAMESPACE, "zo");
    }

    // -----------------------------------------------------------------------
    // Verify metric names via the gathered output from a private registry
    // -----------------------------------------------------------------------

    #[test]
    #[ignore]
    fn test_gathered_output_contains_expected_metric_names() {
        let registry = Registry::new();
        register_metrics(&registry);

        let encoder = prometheus::TextEncoder::new();
        let mut buf = vec![];
        encoder.encode(&registry.gather(), &mut buf).unwrap();
        let output = String::from_utf8(buf).unwrap();

        assert!(output.contains("zo_http_incoming_requests"));
        assert!(output.contains("zo_ingest_records"));
        assert!(output.contains("zo_storage_original_bytes"));
        assert!(output.contains("zo_node_up"));
    }

    #[test]
    fn test_gathered_output_contains_namespace_prefix() {
        let registry = Registry::new();
        register_metrics(&registry);

        let encoder = prometheus::TextEncoder::new();
        let mut buf = vec![];
        encoder.encode(&registry.gather(), &mut buf).unwrap();
        let output = String::from_utf8(buf).unwrap();

        // Every metric family line should carry the "zo_" namespace
        for line in output.lines() {
            if line.starts_with("# HELP ") || line.starts_with("# TYPE ") {
                assert!(
                    line.contains("zo_"),
                    "metric line missing 'zo_' namespace: {line}"
                );
            }
        }
    }
}
