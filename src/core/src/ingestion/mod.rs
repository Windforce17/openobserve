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

use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use chrono::{Datelike, Duration, TimeZone, Timelike, Utc};
use config::{
    SIZE_IN_MB,
    cluster::{LOCAL_NODE, LOCAL_NODE_ID},
    ider::SnowflakeIdGenerator,
    meta::{
        alerts::alert::Alert,
        function::VRLResultResolver,
        self_reporting::usage::{RequestStats, TriggerData, TriggerDataStatus, TriggerDataType},
        stream::{PartitionTimeLevel, StreamParams, StreamPartition, StreamType},
    },
    metrics,
    utils::{flatten, json::*, schema::format_partition_key},
};
use infra::{
    errors::{Error, Result},
    schema::STREAM_RECORD_ID_GENERATOR,
};
use proto::cluster_rpc::IngestionType;
use vrl::compiler::{TargetValueRef, runtime::Runtime};

use super::{
    db::{alerts::alert, pipeline},
    pipeline::batch_execution::ExecutablePipeline,
    self_reporting::publish_triggers_usage,
};
use crate::{
    common::{
        infra::config::{REALTIME_ALERT_TRIGGERS, STREAM_ALERTS},
        meta::{ingestion::IngestionRequest, stream::SchemaRecords},
        utils::js::{
            JSRuntimeConfig, apply_js_fn as apply_js, compile_js_function as compile_js_func,
        },
    },
    service::{
        alerts::alert::AlertExt,
        db::{self, alerts::alert::scheduler_key},
        logs::bulk::TRANSFORM_FAILED,
    },
};

pub mod grpc;
pub mod ingestion_service;
mod segment_mode;

pub use openobserve_vrl::compile_vrl_function;

pub type TriggerAlertData = Vec<(Alert, Vec<Map<String, Value>>)>;

/// Global atomic counter for round-robin distribution of requests across memory table buckets.
/// This ensures even distribution of ingestion load across multiple buckets in axum.
static REQUEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Get the next thread_id using round-robin distribution.
/// This replaces the thread-local approach from actix-web with a request-level distribution.
///
/// The counter will wrap around safely when it reaches usize::MAX:
/// - On 64-bit systems: ~5.8 million years at 100k req/s
/// - On 32-bit systems: wraps after ~12 hours at 100k req/s, but continues working correctly
pub fn get_thread_id() -> usize {
    let cfg = config::get_config();
    // Use wrapping modulo to ensure even distribution across worker threads/buckets
    REQUEST_COUNTER.fetch_add(1, Ordering::Relaxed) % cfg.limit.http_worker_num
}

/// Compile a JS function and return configuration
/// This wraps the common::utils::js::compile_js_function
pub fn compile_js_function(func: &str, org_id: &str) -> Result<JSRuntimeConfig, std::io::Error> {
    compile_js_func(func, org_id)
}

/// Apply a JS function to transform data
/// This wraps the common::utils::js::apply_js_fn
pub fn apply_js_fn(
    js_config: &JSRuntimeConfig,
    row: Value,
    org_id: &str,
    stream_name: &[String],
) -> (Value, Option<String>) {
    apply_js(js_config, row, org_id, stream_name)
}

pub fn apply_vrl_fn(
    runtime: &mut Runtime,
    vrl_runtime: &VRLResultResolver,
    row: Value,
    org_id: &str,
    stream_name: &[String],
) -> (Value, Option<String>) {
    let mut metadata = vrl::value::Value::from(BTreeMap::new());
    metadata.insert("org_id", vrl::value::Value::from(org_id.to_string()));
    metadata.insert(
        "stream_name",
        vrl::value::Value::from(stream_name[0].clone()),
    );
    let mut target = TargetValueRef {
        value: &mut vrl::value::Value::from(&row),
        metadata: &mut metadata,
        secrets: &mut vrl::value::Secrets::new(),
    };

    target
        .secrets
        .insert(stream_name[0].clone(), stream_name[0].clone());

    let timezone = vrl::compiler::TimeZone::Local;
    let result = match vrl::compiler::VrlRuntime::default() {
        vrl::compiler::VrlRuntime::Ast => {
            runtime.resolve(&mut target, &vrl_runtime.program, &timezone)
        }
    };
    match result {
        Ok(res) => match res.try_into() {
            Ok(val) => (val, None),
            Err(err) => {
                metrics::INGEST_ERRORS
                    .with_label_values(&[
                        org_id,
                        StreamType::Logs.as_str(),
                        &format!("{stream_name:?}"),
                        TRANSFORM_FAILED,
                    ])
                    .inc();
                // Log full error with record for debugging
                log::debug!(
                    "{org_id}/{stream_name:?} vrl failed at processing result {err:?} on record {row:?}. Returning original row."
                );
                // Return only error message without sensitive record data
                let clean_err = format!("{org_id}/{stream_name:?} vrl failed: {err:?}");
                (row, Some(clean_err))
            }
        },
        Err(err) => {
            metrics::INGEST_ERRORS
                .with_label_values(&[
                    org_id,
                    StreamType::Logs.as_str(),
                    &format!("{stream_name:?}"),
                    TRANSFORM_FAILED,
                ])
                .inc();
            // Log full error with record for debugging
            log::debug!(
                "{org_id}/{stream_name:?} vrl runtime failed at getting result {err:?} on record {row:?}. Returning original row."
            );
            // Return only error message without sensitive record data
            let clean_err = format!("{org_id}/{stream_name:?} vrl runtime error: {err:?}");
            (row, Some(clean_err))
        }
    }
}

pub async fn get_stream_partition_keys(
    org_id: &str,
    stream_type: &StreamType,
    stream_name: &str,
) -> Vec<StreamPartition> {
    let stream_settings = infra::schema::get_settings(org_id, stream_name, *stream_type)
        .await
        .unwrap_or_default();
    stream_settings.partition_keys
}

#[inline(always)]
pub async fn get_stream_executable_pipelines(stream: &StreamParams) -> Vec<ExecutablePipeline> {
    pipeline::get_executable_pipelines(stream).await
}

pub async fn get_stream_alerts(
    streams: &[StreamParams],
    stream_alerts_map: &mut HashMap<String, Vec<Alert>>,
) {
    for stream in streams {
        let key = alert::cache_stream_key(&stream.org_id, stream.stream_type, &stream.stream_name);
        if stream_alerts_map.contains_key(&key) {
            continue;
        }

        let stream_alerts_cacher = STREAM_ALERTS.read().await;
        let alerts_id_list = stream_alerts_cacher.get(&key);
        if alerts_id_list.is_none() {
            continue;
        }
        let mut alerts_list = vec![];
        for alert_id in alerts_id_list.unwrap().iter() {
            if let Some((_, alert)) = alert::get_alert_from_cache(&stream.org_id, alert_id).await {
                alerts_list.push(alert);
            }
        }

        let triggers_cache = REALTIME_ALERT_TRIGGERS.read().await;
        let alerts = alerts_list
            .into_iter()
            .filter(|alert| alert.enabled && alert.is_real_time)
            .filter(|alert| {
                let key = format!("{}/{}", stream.org_id, alert.id.as_ref().unwrap());
                match triggers_cache.get(&key) {
                    Some(v) => !v.is_silenced,
                    None => true,
                }
            })
            .collect::<Vec<_>>();
        if alerts.is_empty() {
            return;
        }
        stream_alerts_map.insert(key, alerts);
    }
}

pub async fn evaluate_trigger(triggers: TriggerAlertData) {
    if triggers.is_empty() {
        return;
    }
    let mut trigger_usage_reports = vec![];
    for (alert, val) in triggers.iter() {
        let module_key = scheduler_key(alert.id);
        let now = Utc::now().timestamp_micros();
        let mut trigger_data_stream = TriggerData {
            _timestamp: now,
            org: alert.org_id.to_string(),
            module: TriggerDataType::Alert,
            key: format!("{}/{module_key}", alert.name),
            next_run_at: now,
            is_realtime: true,
            is_silenced: false,
            status: TriggerDataStatus::Completed,
            start_time: now,
            end_time: 0,
            retries: 0,
            error: None,
            success_response: None,
            is_partial: None,
            delay_in_secs: None,
            evaluation_took_in_secs: None,
            source_node: Some(LOCAL_NODE.name.clone()),
            query_took: None,
            scheduler_trace_id: None,
            time_in_queue_ms: None,
            ..Default::default()
        };
        let trace_id = config::ider::generate_trace_id();
        let trace_id = format!("eval_trigg_{trace_id}");
        log::info!(
            "Evaluating trigger for alert: {}/{} with trace id {trace_id}",
            alert.org_id,
            alert.name
        );
        match alert
            .send_notification(&trace_id, val, now, None, now)
            .await
        {
            Err(e) => {
                log::error!("Failed to send notification: {e}");
                trigger_data_stream.status = TriggerDataStatus::Failed;
                trigger_data_stream.error =
                    Some(format!("error sending notification for alert: {e}"));
            }
            Ok((success_msg, error_msg)) => {
                let success_msg = success_msg.trim().to_owned();
                let error_msg = error_msg.trim().to_owned();
                if !error_msg.is_empty() {
                    trigger_data_stream.error = Some(error_msg);
                }
                if !success_msg.is_empty() {
                    trigger_data_stream.success_response = Some(success_msg);
                }
                if alert.trigger_condition.silence > 0 {
                    log::debug!(
                        "Realtime alert {}/{}/{}/{} triggered successfully, hence applying silence period",
                        alert.org_id,
                        alert.stream_type,
                        alert.stream_name,
                        alert.name
                    );

                    let next_run_at = Utc::now().timestamp_micros()
                        + Duration::try_minutes(alert.trigger_condition.silence)
                            .unwrap()
                            .num_microseconds()
                            .unwrap();
                    // After the notification is sent successfully, we need to update
                    // the silence period of the trigger
                    if let Err(e) = db::scheduler::update_trigger(
                        db::scheduler::Trigger {
                            org: alert.org_id.to_string(),
                            module: db::scheduler::TriggerModule::Alert,
                            module_key,
                            is_silenced: true,
                            is_realtime: true,
                            next_run_at,
                            ..Default::default()
                        },
                        false,
                        "",
                    )
                    .await
                    {
                        log::error!("Failed to update trigger: {e}");
                    }
                    trigger_data_stream.next_run_at = next_run_at;
                }
            }
        }
        trigger_data_stream.end_time = Utc::now().timestamp_micros();
        // Let all the alerts send notifications first
        trigger_usage_reports.push(trigger_data_stream);
    }

    for trigger_data_stream in trigger_usage_reports {
        publish_triggers_usage(trigger_data_stream);
    }
}

pub fn get_write_partition_key(
    timestamp: i64,
    partition_keys: &Vec<StreamPartition>,
    time_level: PartitionTimeLevel,
    local_val: &Map<String, Value>,
    suffix: Option<&str>,
) -> String {
    // Runs once per ingested record. Same text as chrono's "%Y/%m/%d/%H"
    // ("%Y/%m/%d/00" for daily), written digit by digit: chrono re-parses the
    // format string on every call.
    let time = Utc.timestamp_nanos(timestamp * 1000);
    let hour = match time_level {
        PartitionTimeLevel::Unset | PartitionTimeLevel::Hourly => time.hour(),
        PartitionTimeLevel::Daily => 0,
    };
    let mut time_key = String::with_capacity(64);
    let year = time.year();
    if (0..=9999).contains(&year) {
        push_zero_padded_digits(&mut time_key, year as u32, 4);
    } else {
        // chrono's %Y adds a sign outside 0..=9999; keep its text.
        time_key.push_str(&time.format("%Y").to_string());
    }
    time_key.push('/');
    push_zero_padded_digits(&mut time_key, time.month(), 2);
    time_key.push('/');
    push_zero_padded_digits(&mut time_key, time.day(), 2);
    time_key.push('/');
    push_zero_padded_digits(&mut time_key, hour, 2);
    if let Some(s) = suffix {
        time_key.push('/');
        time_key.push_str(s);
    } else {
        time_key.push_str("/default");
    }
    for key in partition_keys {
        if key.disabled {
            continue;
        }
        let val = match local_val.get(&key.field) {
            Some(v) => get_string_value(v),
            None => "null".to_string(),
        };
        let val = key.get_partition_key(&val);
        time_key.push('/');
        time_key.push_str(&format_partition_key(&val));
    }
    time_key
}

/// Appends the last `width` decimal digits of `value`, zero-padded.
fn push_zero_padded_digits(out: &mut String, value: u32, width: u32) {
    for exp in (0..width).rev() {
        let digit = (value / 10u32.pow(exp)) % 10;
        out.push(char::from(b'0' + digit as u8));
    }
}

pub fn init_functions_runtime() -> Runtime {
    crate::common::utils::functions::init_vrl_runtime()
}

/// Write ingested records for `(org_id, stream_type, stream_name)`.
///
/// In segment WAL mode (`ingest_segment_mode == true`), appends straight to
/// `segment_wal::global_buffer()` without touching `ingester::get_writer`
/// (avoiding legacy WAL creation, memtable allocation, and background writer
/// thread overhead). In legacy mode, resolves the thread-local writer and
/// delegates to [`write_file`].
pub async fn write_stream_file(
    thread_id: usize,
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    buf: HashMap<String, SchemaRecords>,
    fsync: bool,
) -> Result<RequestStats> {
    if config::get_config().common.ingest_segment_mode {
        let entries = build_ingester_entries(org_id, stream_name, buf);
        let (entries_records, entries_size) = sum_entry_stats(&entries);
        segment_mode::append_entries(
            segment_wal::global_buffer(),
            org_id,
            stream_type,
            stream_name,
            &entries,
        )?;
        return Ok(RequestStats {
            size: entries_size as f64 / SIZE_IN_MB,
            records: entries_records as i64,
            ..Default::default()
        });
    }
    let writer = ingester::get_writer(thread_id, org_id, stream_type.as_str(), stream_name).await;
    write_file(&writer, org_id, stream_name, buf, fsync).await
}

fn build_ingester_entries(
    org_id: &str,
    stream_name: &str,
    buf: HashMap<String, SchemaRecords>,
) -> Vec<ingester::Entry> {
    buf.into_iter()
        .filter_map(|(hour_key, entry)| {
            if entry.records.is_empty() {
                None
            } else {
                Some(ingester::Entry {
                    org_id: Arc::from(org_id),
                    stream: Arc::from(stream_name),
                    schema: Some(entry.schema),
                    schema_key: Arc::from(entry.schema_key.as_str()),
                    partition_key: Arc::from(hour_key.as_str()),
                    data: entry.records,
                    data_size: entry.records_size,
                    batch: None,
                })
            }
        })
        .collect()
}

fn sum_entry_stats(entries: &[ingester::Entry]) -> (usize, usize) {
    entries
        .iter()
        .map(|entry| (entry.data.len(), entry.data_size))
        .fold((0, 0), |(acc_records, acc_size), (records, size)| {
            (acc_records + records, acc_size + size)
        })
}

pub async fn write_file(
    writer: &Arc<ingester::Writer>,
    org_id: &str,
    stream_name: &str,
    buf: HashMap<String, SchemaRecords>,
    fsync: bool,
) -> Result<RequestStats> {
    let mut req_stats = RequestStats::default();
    let entries = build_ingester_entries(org_id, stream_name, buf);
    let (entries_records, entries_size) = sum_entry_stats(&entries);
    if config::get_config().common.ingest_segment_mode {
        // S3-first ingest (DESIGN-SEGMENT-WAL.md): the same arrow conversion
        // as the legacy writer, but the batches go to the in-process segment
        // buffer the flusher ships, instead of the memtable/WAL. Errors —
        // including the buffer-full ResourceError that becomes a 503 —
        // propagate to the caller that acks.
        let stream_type = segment_mode::stream_type_from_writer_key(&writer.get_key_str())?;
        segment_mode::append_entries(
            segment_wal::global_buffer(),
            org_id,
            stream_type,
            stream_name,
            &entries,
        )?;
    } else if let Err(e) = writer.write_batch(entries, fsync).await {
        log::error!(
            "ingestion write file for stream {}/{} error: {}",
            writer.get_key_str(),
            stream_name,
            e
        );
        // preserve the error KIND (exactly like the segment branch above):
        // flattening everything into IngestionError erased backpressure, so
        // `write_failure_status_code` could never map it to a retryable 503
        // and clients treated memtable/queue-full as a permanent 500
        return Err(map_ingester_write_error(e));
    }

    req_stats.size += entries_size as f64 / SIZE_IN_MB;
    req_stats.records += entries_records as i64;
    Ok(req_stats)
}

/// Map a legacy-writer error to the infra error kind the ack path switches
/// on: resource exhaustion — memtable overflow, a full WAL write queue, the
/// memory/disk circuit breakers — becomes [`Error::ResourceError`], which
/// `write_failure_status_code` (and every HTTP error mapper) turns into a
/// retryable 503. Everything else stays [`Error::IngestionError`] (500).
fn map_ingester_write_error(e: ingester::errors::Error) -> Error {
    use ingester::errors::Error as IngesterError;
    match &e {
        IngesterError::MemoryTableOverflowError {}
        | IngesterError::MemoryCircuitBreakerError {}
        | IngesterError::DiskCircuitBreakerError {}
        | IngesterError::WalError {
            source: wal::Error::WriteQueueFull { .. },
        } => Error::ResourceError(e.to_string()),
        _ => Error::IngestionError(e.to_string()),
    }
}

pub async fn check_ingestion_allowed(
    org_id: &str,
    stream_type: StreamType,
    stream_name: Option<&str>,
) -> Result<()> {
    if !LOCAL_NODE.is_ingester() {
        return Err(Error::IngestionError("not an ingester".to_string()));
    }

    // check if the org is blocked
    if !db::file_list::BLOCKED_ORGS.is_empty()
        && db::file_list::BLOCKED_ORGS.contains(&org_id.to_string())
    {
        return Err(Error::IngestionError(format!(
            "Quota exceeded for this organization [{org_id}]"
        )));
    }

    // check if we are allowed to ingest
    if let Some(stream_name) = stream_name
        && db::compact::retention::is_deleting_stream(org_id, stream_type, stream_name, None)
    {
        return Err(Error::IngestionError(format!(
            "stream [{stream_name}] is being deleted"
        )));
    }

    #[cfg(feature = "cloud")]
    {
        if !super::organization::is_org_in_free_trial_period(org_id).await? {
            return Err(Error::TrialPeriodExpired);
        }
    }

    // check memory circuit breaker
    ingester::check_memory_circuit_breaker().map_err(|e| Error::ResourceError(e.to_string()))?;

    // check disk circuit breaker
    ingester::check_disk_circuit_breaker().map_err(|e| Error::ResourceError(e.to_string()))?;

    // check memtable
    ingester::check_memtable_size().map_err(|e| Error::ResourceError(e.to_string()))?;

    Ok(())
}

pub fn get_val_for_attr(attr_val: &Value) -> Value {
    let local_val = attr_val.as_object().unwrap();
    if let Some((key, value)) = local_val.into_iter().next() {
        match key.as_str() {
            "stringValue" | "string_value" => {
                return json!(get_string_value(value));
            }
            "boolValue" | "bool_value" => {
                return json!(value.as_bool().unwrap_or(false).to_string());
            }
            "intValue" | "int_value" => {
                return json!(get_int_value(value).to_string());
            }
            "doubleValue" | "double_value" => {
                return json!(get_float_value(value).to_string());
            }

            "bytesValue" | "bytes_value" => {
                return json!(value.as_str().unwrap_or("").to_string());
            }

            "arrayValue" | "array_value" => {
                let mut vals = vec![];
                for item in value
                    .get("values")
                    .unwrap()
                    .as_array()
                    .unwrap_or(&vec![])
                    .iter()
                {
                    vals.push(get_val_for_attr(item));
                }
                return json!(vals);
            }

            "kvlistValue" | "kvlist_value" => {
                let mut vals = Map::new();
                for item in value
                    .get("values")
                    .unwrap()
                    .as_array()
                    .unwrap_or(&vec![])
                    .iter()
                {
                    let mut key = item.get("key").unwrap().as_str().unwrap_or("").to_string();
                    flatten::format_key(&mut key);
                    let value = item.get("value").unwrap().clone();
                    vals.insert(key, get_val_for_attr(&value));
                }
                return json!(vals);
            }

            _ => {
                return json!(get_string_value(value));
            }
        }
    };
    attr_val.clone()
}

pub fn get_val_with_type_retained(val: &Value) -> Value {
    match val {
        Value::String(val) => {
            json!(val)
        }
        Value::Bool(val) => {
            json!(val)
        }
        Value::Number(val) => {
            json!(val)
        }
        Value::Array(val) => {
            json!(val)
        }
        Value::Object(val) => {
            json!(val)
        }
        Value::Null => Value::Null,
    }
}

/// Fill `streams_need_original` with whether each stream stores the raw
/// `_original` record (per its `store_original_data` setting).
pub async fn get_original_data_streams(
    streams: &[StreamParams],
    streams_need_original: &mut HashMap<String, bool>,
) {
    for stream in streams {
        if streams_need_original.contains_key(stream.stream_name.as_str()) {
            continue;
        }
        let stream_settings =
            infra::schema::get_settings(&stream.org_id, &stream.stream_name, stream.stream_type)
                .await
                .unwrap_or_default();
        streams_need_original.insert(
            stream.stream_name.to_string(),
            stream_settings.store_original_data,
        );
    }
}

/// Calls the SnowflakeIdGenerator instance associated with this stream to generate a new i64 ID.
pub fn generate_record_id(org_id: &str, stream_name: &str, stream_type: &StreamType) -> i64 {
    let key = format!("{org_id}/{stream_type}/{stream_name}");
    STREAM_RECORD_ID_GENERATOR
        .entry(key)
        .or_insert_with(|| SnowflakeIdGenerator::new(LOCAL_NODE_ID.load(Ordering::Relaxed)))
        .generate()
}

pub fn create_log_ingestion_req(
    ingestion_type: i32,
    data: bytes::Bytes,
) -> Result<IngestionRequest> {
    match IngestionType::try_from(ingestion_type) {
        Ok(IngestionType::Json) => Ok(IngestionRequest::JSON(data)),
        Ok(IngestionType::Multi) => Ok(IngestionRequest::Multi(data)),
        Ok(IngestionType::Usage) => Ok(IngestionRequest::Usage(data)),
        Ok(IngestionType::Rum) => Ok(IngestionRequest::RUM(data)),
        _ => Err(Error::IngestionError(
            "Ingestion type not yet supported".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use infra::schema::{STREAM_SETTINGS, unwrap_stream_settings};

    use super::*;

    #[test]
    fn test_format_partition_key() {
        assert_eq!(format_partition_key("default/olympics"), "defaultolympics");
    }

    #[test]
    fn test_get_write_partition_key() {
        let mut local_val = Map::new();
        local_val.insert("country".to_string(), Value::String("USA".to_string()));
        local_val.insert("sport".to_string(), Value::String("basketball".to_string()));
        assert_eq!(
            get_write_partition_key(
                1620000000,
                &vec![
                    StreamPartition::new("country"),
                    StreamPartition::new("sport")
                ],
                PartitionTimeLevel::Hourly,
                &local_val,
                None
            ),
            "1970/01/01/00/default/country=USA/sport=basketball"
        );
    }

    #[test]
    fn test_get_write_partition_key_no_partition_keys() {
        let mut local_val = Map::new();
        local_val.insert("country".to_string(), Value::String("USA".to_string()));
        local_val.insert("sport".to_string(), Value::String("basketball".to_string()));
        assert_eq!(
            get_write_partition_key(
                1620000000,
                &vec![],
                PartitionTimeLevel::Hourly,
                &local_val,
                None
            ),
            "1970/01/01/00/default"
        );
    }

    #[test]
    fn test_get_write_partition_key_no_partition_keys_no_local_val() {
        assert_eq!(
            get_write_partition_key(
                1620000000,
                &vec![],
                PartitionTimeLevel::Hourly,
                &Map::new(),
                None
            ),
            "1970/01/01/00/default"
        );
    }

    /// The implementation before digit-by-digit formatting.
    fn reference_write_partition_key(
        timestamp: i64,
        partition_keys: &Vec<StreamPartition>,
        time_level: PartitionTimeLevel,
        local_val: &Map<String, Value>,
        suffix: Option<&str>,
    ) -> String {
        let mut time_key = match time_level {
            PartitionTimeLevel::Unset | PartitionTimeLevel::Hourly => Utc
                .timestamp_nanos(timestamp * 1000)
                .format("%Y/%m/%d/%H")
                .to_string(),
            PartitionTimeLevel::Daily => Utc
                .timestamp_nanos(timestamp * 1000)
                .format("%Y/%m/%d/00")
                .to_string(),
        };
        if let Some(s) = suffix {
            time_key.push_str(&format!("/{s}"));
        } else {
            time_key.push_str("/default");
        }
        for key in partition_keys {
            if key.disabled {
                continue;
            }
            let val = match local_val.get(&key.field) {
                Some(v) => get_string_value(v),
                None => "null".to_string(),
            };
            let val = key.get_partition_key(&val);
            time_key.push_str(&format!("/{}", format_partition_key(&val)));
        }
        time_key
    }

    #[test]
    fn test_get_write_partition_key_matches_strftime() {
        // Largest |micros| for which `timestamp * 1000` fits in i64.
        let max_us = i64::MAX / 1000;
        let mut timestamps = vec![
            0,
            1,
            -1,
            1620000000,
            3_599_999_999,
            3_600_000_000,
            -3_600_000_001,
            951_782_400_000_000, // 2000-02-29T00:00:00Z
            1_793_000_000_000_000,
            max_us,
            -max_us,
        ];
        let mut state: u64 = 7;
        for _ in 0..20_000 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            timestamps.push(((state >> 1) as i64) % max_us * if state & 1 == 0 { 1 } else { -1 });
        }
        let mut disabled = StreamPartition::new("sport");
        disabled.disabled = true;
        let partition_keys = vec![
            StreamPartition::new("country"),
            StreamPartition::new("missing"),
            disabled,
        ];
        let mut local_val = Map::new();
        local_val.insert("country".to_string(), Value::String("U/SA".to_string()));
        local_val.insert("sport".to_string(), Value::String("basketball".to_string()));
        for ts in timestamps {
            for level in [
                PartitionTimeLevel::Unset,
                PartitionTimeLevel::Hourly,
                PartitionTimeLevel::Daily,
            ] {
                for suffix in [None, Some("suffix")] {
                    for keys in [&vec![], &partition_keys] {
                        assert_eq!(
                            get_write_partition_key(ts, keys, level, &local_val, suffix),
                            reference_write_partition_key(ts, keys, level, &local_val, suffix),
                            "ts {ts} level {level:?} suffix {suffix:?}"
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_get_stream_partition_keys() {
        let mut meta = HashMap::new();
        meta.insert(
            "settings".to_string(),
            r#"{"partition_keys": {"country": "country", "sport": "sport"}}"#.to_string(),
        );
        let schema = arrow_schema::Schema::empty().with_metadata(meta);
        let settings = unwrap_stream_settings(&schema).unwrap();
        let mut w = STREAM_SETTINGS.write().await;
        w.insert("default/logs/olympics".to_string(), settings);
        infra::schema::set_stream_settings_atomic(w.clone());
        drop(w);
        let keys = get_stream_partition_keys("default", &StreamType::Logs, "olympics").await;
        assert_eq!(
            keys,
            vec![
                StreamPartition::new("country"),
                StreamPartition::new("sport")
            ]
        );
    }

    #[tokio::test]
    async fn test_compile_vrl_function() {
        let result = compile_vrl_function(
            r#"if .country == "USA" {
                ..country = "United States"
            }"#,
            "default",
        );
        assert!(result.is_err())
    }

    #[test]
    fn test_get_val_with_type_retained_string() {
        let v = Value::String("hello".to_string());
        assert_eq!(get_val_with_type_retained(&v), json!("hello"));
    }

    #[test]
    fn test_get_val_with_type_retained_bool() {
        assert_eq!(get_val_with_type_retained(&Value::Bool(true)), json!(true));
        assert_eq!(
            get_val_with_type_retained(&Value::Bool(false)),
            json!(false)
        );
    }

    #[test]
    fn test_get_val_with_type_retained_number() {
        let n = Value::Number(serde_json::Number::from(42));
        assert_eq!(get_val_with_type_retained(&n), json!(42));
    }

    #[test]
    fn test_get_val_with_type_retained_null() {
        assert_eq!(get_val_with_type_retained(&Value::Null), Value::Null);
    }

    #[test]
    fn test_get_val_with_type_retained_array() {
        let arr = Value::Array(vec![json!(1), json!(2)]);
        assert_eq!(get_val_with_type_retained(&arr), json!([1, 2]));
    }

    #[test]
    fn test_get_val_for_attr_string_value() {
        let attr = json!({"stringValue": "hello"});
        assert_eq!(get_val_for_attr(&attr), json!("hello"));
    }

    #[test]
    fn test_get_val_for_attr_int_value() {
        let attr = json!({"intValue": "42"});
        let result = get_val_for_attr(&attr);
        assert_eq!(result.as_str().unwrap(), "42");
    }

    #[test]
    fn test_get_val_for_attr_bool_value() {
        let attr = json!({"boolValue": true});
        let result = get_val_for_attr(&attr);
        assert_eq!(result.as_str().unwrap(), "true");
    }

    #[test]
    fn test_get_val_for_attr_double_value() {
        let attr = json!({"doubleValue": 3.25});
        let result = get_val_for_attr(&attr);
        assert_eq!(result.as_str().unwrap(), "3.25");
    }

    #[test]
    fn test_get_val_for_attr_bytes_value() {
        let attr = json!({"bytesValue": "aGVsbG8="});
        let result = get_val_for_attr(&attr);
        assert_eq!(result.as_str().unwrap(), "aGVsbG8=");
    }

    #[test]
    fn test_get_val_for_attr_array_value() {
        let attr = json!({
            "arrayValue": {
                "values": [
                    {"stringValue": "hello"},
                    {"intValue": "42"}
                ]
            }
        });
        let result = get_val_for_attr(&attr);
        let arr = result.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0].as_str().unwrap(), "hello");
        assert_eq!(arr[1].as_str().unwrap(), "42");
    }

    #[test]
    fn test_get_val_for_attr_kvlist_value() {
        let attr = json!({
            "kvlistValue": {
                "values": [
                    {"key": "my_key", "value": {"stringValue": "my_val"}}
                ]
            }
        });
        let result = get_val_for_attr(&attr);
        let obj = result.as_object().unwrap();
        assert!(obj.contains_key("my_key"));
        assert_eq!(obj["my_key"].as_str().unwrap(), "my_val");
    }

    #[test]
    fn test_get_val_for_attr_unknown_key_returns_string() {
        // Unknown keys fall through to the default case which calls get_string_value
        let attr = json!({"unknownKey": "somevalue"});
        let result = get_val_for_attr(&attr);
        assert_eq!(result.as_str().unwrap(), "somevalue");
    }

    #[test]
    fn test_get_val_for_attr_snake_case_string_value() {
        let attr = json!({"string_value": "hello_snake"});
        let result = get_val_for_attr(&attr);
        assert_eq!(result.as_str().unwrap(), "hello_snake");
    }

    #[test]
    fn test_get_val_with_type_retained_object() {
        let obj = Value::Object({
            let mut m = serde_json::Map::new();
            m.insert("k".to_string(), json!("v"));
            m
        });
        let result = get_val_with_type_retained(&obj);
        assert_eq!(result["k"].as_str().unwrap(), "v");
    }

    #[test]
    fn test_get_thread_id_is_bounded_by_worker_num() {
        let thread_id = get_thread_id();
        let worker_num = config::get_config().limit.http_worker_num;
        assert!(thread_id < worker_num);
    }

    #[test]
    fn test_generate_record_id_is_positive() {
        let id = generate_record_id("org1", "mystream", &StreamType::Logs);
        assert!(id > 0);
    }

    #[test]
    fn test_generate_record_id_increments_monotonically() {
        let id1 = generate_record_id("org1", "mystream", &StreamType::Logs);
        let id2 = generate_record_id("org1", "mystream", &StreamType::Logs);
        assert!(id2 > id1);
    }

    #[test]
    fn test_create_log_ingestion_req_json() {
        let data = bytes::Bytes::from("{}");
        let result = create_log_ingestion_req(0, data);
        assert!(result.is_ok());
        assert!(matches!(result.unwrap(), IngestionRequest::JSON(_)));
    }

    #[test]
    fn test_create_log_ingestion_req_invalid_type() {
        let data = bytes::Bytes::from("{}");
        let result = create_log_ingestion_req(99, data);
        assert!(result.is_err());
    }

    /// The legacy write path must PRESERVE the writer's error kind:
    /// flattening every failure into `IngestionError` made
    /// `write_failure_status_code`'s `ResourceError` arm unreachable, so
    /// genuine backpressure (memtable overflow, WAL queue full, circuit
    /// breakers) surfaced as a permanent-looking 500 that OTLP/HTTP
    /// shippers do NOT retry — dropping the records on the floor.
    #[test]
    fn test_map_ingester_write_error_backpressure_survives_to_503() {
        use crate::logs::{StreamWriteFailure, write_failure_status_code};

        let backpressure = [
            ingester::errors::Error::MemoryTableOverflowError {},
            ingester::errors::Error::MemoryCircuitBreakerError {},
            ingester::errors::Error::DiskCircuitBreakerError {},
            ingester::errors::Error::WalError {
                source: wal::Error::WriteQueueFull { idx: 3 },
            },
        ];
        for e in backpressure {
            let detail = e.to_string();
            let mapped = map_ingester_write_error(e);
            assert!(
                matches!(&mapped, Error::ResourceError(m) if m.contains(&detail)),
                "backpressure must map to ResourceError, got {mapped:?}"
            );
            let failures = [StreamWriteFailure {
                stream_name: "default".to_string(),
                records: 1,
                error: mapped,
                permanent_rejection: false,
            }];
            assert_eq!(
                write_failure_status_code(&failures),
                503,
                "backpressure must ack as a retryable 503"
            );
        }

        // everything else keeps the 500-shaped kind — including WAL errors
        // that are NOT the queue-full form
        for e in [
            ingester::errors::Error::NotImplemented,
            ingester::errors::Error::WalError {
                source: wal::Error::ChecksumMismatch {
                    expected: 1,
                    actual: 2,
                },
            },
        ] {
            let mapped = map_ingester_write_error(e);
            assert!(
                matches!(&mapped, Error::IngestionError(_)),
                "non-backpressure must stay IngestionError, got {mapped:?}"
            );
            let failures = [StreamWriteFailure {
                stream_name: "default".to_string(),
                records: 1,
                error: mapped,
                permanent_rejection: false,
            }];
            assert_eq!(write_failure_status_code(&failures), 500);
        }
    }
}
