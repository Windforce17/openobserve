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
    collections::HashMap,
    sync::{Arc, LazyLock as Lazy, OnceLock},
};

use arc_swap::ArcSwap;
use chrono::Utc;
use config::{
    BLOOM_FILTER_DEFAULT_FIELDS, ID_COL_NAME, ORIGINAL_DATA_COL_NAME, RwAHashMap, RwHashMap,
    RwHashSet, SQL_FULL_TEXT_SEARCH_FIELDS, TIMESTAMP_COL_NAME, get_config,
    ider::SnowflakeIdGenerator,
    meta::stream::{PartitionTimeLevel, StreamSettings, StreamType},
    stats::MemorySize,
    utils::{json, schema_ext::SchemaExt, time::now_micros},
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use serde::Serialize;

use crate::{
    db as infra_db,
    errors::{DbError, Error, Result},
};

pub mod fields;
pub mod history;

pub static STREAM_SCHEMAS: Lazy<RwAHashMap<String, Vec<(i64, Schema)>>> =
    Lazy::new(Default::default);
pub static STREAM_SCHEMAS_LATEST: Lazy<RwAHashMap<String, SchemaCache>> =
    Lazy::new(Default::default);
pub static STREAM_SETTINGS: Lazy<RwAHashMap<String, StreamSettings>> = Lazy::new(Default::default);
/// Used for filtering records when a stream is configured to store original unflattened records
/// use a RwHashMap instead of RwAHashMap because of high write ratio as
/// SnowflakeIdGenerator::generate() requires a &mut
pub static STREAM_RECORD_ID_GENERATOR: Lazy<RwHashMap<String, SnowflakeIdGenerator>> =
    Lazy::new(Default::default);
/// Cache if the stream stats exist, used for calculating stats
pub static STREAM_STATS_EXISTS: Lazy<RwHashSet<String>> = Lazy::new(Default::default);

// atomic version of cache
type StreamSettingsCache = hashbrown::HashMap<String, StreamSettings>;
static STREAM_SETTINGS_ATOMIC: Lazy<ArcSwap<StreamSettingsCache>> =
    Lazy::new(|| ArcSwap::from(Arc::new(hashbrown::HashMap::new())));

pub const SCHEMA_KEY: &str = "/schema/";
/// Coordinator events under this prefix carry, as a JSON array, the fields
/// just registered in `schema_fields` for the stream named by the rest of
/// the key.
pub const FIELDS_EVENT_PREFIX: &str = "/schema_fields/";

pub async fn init() -> Result<()> {
    history::init().await?;
    Ok(())
}

pub fn get_stream_settings_atomic(key: &str) -> Option<StreamSettings> {
    STREAM_SETTINGS_ATOMIC.load().get(key).cloned()
}

pub fn set_stream_settings_atomic(settings: StreamSettingsCache) {
    STREAM_SETTINGS_ATOMIC.store(Arc::new(settings));
}

pub async fn get_stream_schema_from_cache(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
) -> Option<Schema> {
    let key = mk_key(org_id, stream_type, stream_name);
    let cache_key = key.strip_prefix(SCHEMA_KEY).unwrap();
    STREAM_SCHEMAS_LATEST
        .read()
        .await
        .get(cache_key)
        .map(|schema| schema.schema().as_ref().clone())
}

pub fn mk_key(org_id: &str, stream_type: StreamType, stream_name: &str) -> String {
    format!("{SCHEMA_KEY}{org_id}/{stream_type}/{stream_name}")
}

pub async fn exists(org_id: &str, stream_type: StreamType, stream_name: &str) -> bool {
    let Ok(schema) = get_cache(org_id, stream_name, stream_type).await else {
        return false;
    };
    !schema.is_empty()
}

pub async fn get(org_id: &str, stream_name: &str, stream_type: StreamType) -> Result<Schema> {
    let schema = get_cache(org_id, stream_name, stream_type).await?;
    Ok(schema.schema().as_ref().clone())
}

pub async fn get_cache(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
) -> Result<SchemaCache> {
    let key = mk_key(org_id, stream_type, stream_name);
    let cache_key = key.strip_prefix(SCHEMA_KEY).unwrap();
    if let Some(schema) = STREAM_SCHEMAS_LATEST.read().await.get(cache_key).cloned() {
        return Ok(schema);
    }

    // Get from DB without holding any locks
    let db_schema = get_from_db(org_id, stream_name, stream_type).await?;
    // if the schema is empty, return an empty schema , Don't write to cache
    if db_schema.fields().is_empty() && db_schema.metadata().is_empty() {
        return Ok(SchemaCache::new(db_schema));
    }
    let schema = SchemaCache::new(db_schema);

    // Only acquire write lock after DB read is complete
    let mut write_guard = STREAM_SCHEMAS_LATEST.write().await;
    // Check again before inserting in case another thread updated while we were reading DB
    if let Some(schema) = write_guard.get(cache_key) {
        Ok(schema.clone())
    } else {
        write_guard.insert(cache_key.to_string(), schema.clone());
        Ok(schema)
    }
}

pub async fn get_from_db(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
) -> Result<Schema> {
    let key = mk_key(org_id, stream_type, stream_name);
    let db = infra_db::get_db().await;
    let schema = match db.get(&key).await {
        Err(e) => {
            if let Error::DbError(DbError::KeyNotExists(_)) = e {
                Schema::empty()
            } else {
                return Err(Error::Message(format!("Error getting schema: {e}")));
            }
        }
        Ok(v) => {
            let schemas: Result<Vec<Schema>> = json::from_slice(&v).map_err(|e| e.into());
            if let Ok(mut schemas) = schemas {
                if schemas.is_empty() {
                    Schema::empty()
                } else {
                    schemas.remove(schemas.len() - 1)
                }
            } else {
                json::from_slice(&v)?
            }
        }
    };
    if schema.fields().is_empty() && schema.metadata().is_empty() {
        // no such stream: rows without a schema value are leftovers
        return Ok(schema);
    }
    with_registered_fields(key.strip_prefix(SCHEMA_KEY).unwrap(), schema).await
}

/// `schema` with `fields` applied: a field is added, or replaces the one of
/// the same name unless that one already has a type the field's type widens
/// to. `None` when nothing changes. Added fields leave the result sorted by
/// name, as a schema merge does.
///
/// Types only ever widen, in `meta` as in `schema_fields`, so the wider of
/// two is the later one: keeping it makes the result independent of the
/// order the fields arrive in (events are neither ordered nor delivered
/// once), and a node that registered a field with a stale cache cannot
/// narrow the type the stream already had.
pub fn overlay_fields(schema: &Schema, fields: &[Field]) -> Option<Schema> {
    if fields.is_empty() {
        return None;
    }
    let positions = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(position, field)| (field.name().as_str(), position))
        .collect::<hashbrown::HashMap<_, _>>();
    let mut merged: Option<Vec<FieldRef>> = None;
    let mut added = false;
    for field in fields {
        match positions.get(field.name().as_str()) {
            Some(position) if schema.field(*position) == field => {}
            Some(position)
                if schema.field(*position).data_type() != field.data_type()
                    && is_widening_conversion(
                        field.data_type(),
                        schema.field(*position).data_type(),
                    ) => {}
            Some(position) => {
                merged.get_or_insert_with(|| schema.fields().to_vec())[*position] =
                    Arc::new(field.clone());
            }
            None => {
                merged
                    .get_or_insert_with(|| schema.fields().to_vec())
                    .push(Arc::new(field.clone()));
                added = true;
            }
        }
    }
    let mut merged = merged?;
    if added {
        merged.sort_by(|left, right| left.name().cmp(right.name()));
    }
    Some(Schema::new_with_metadata(merged, schema.metadata().clone()))
}

/// The schema of a stream as every node must see it: the `meta` value with
/// the stream's `schema_fields` rows applied. Every code path that reads a
/// stream schema from `meta` goes through here, whatever
/// `ZO_SCHEMA_FIELD_REGISTRY` says.
pub async fn with_registered_fields(stream_key: &str, schema: Schema) -> Result<Schema> {
    let registered = fields::list_stream(stream_key).await?;
    Ok(overlay_fields(&schema, &registered).unwrap_or(schema))
}

/// The casts an ingest request applies after a merge of the `meta` value of
/// a stream that has rows. That merge compared `inferred` with the `meta`
/// value alone, and a row can give a field another type than the one found
/// there: for the inferred fields that have a row, its conclusion is replaced
/// by a cast to the type of `effective` wherever the inferred type differs.
fn casts_with_registered_fields(
    effective: &Schema,
    registered: &[Field],
    inferred: &Schema,
    mut field_datatype_delta: Vec<Field>,
) -> Vec<Field> {
    let registered = registered
        .iter()
        .map(|field| field.name().as_str())
        .collect::<hashbrown::HashSet<_>>();
    let inferred = inferred
        .fields()
        .iter()
        .filter(|field| registered.contains(field.name().as_str()))
        .map(|field| (field.name().as_str(), field.data_type()))
        .collect::<hashbrown::HashMap<_, _>>();
    if inferred.is_empty() {
        return field_datatype_delta;
    }
    field_datatype_delta.retain(|field| !inferred.contains_key(field.name().as_str()));
    for field in effective.fields() {
        if let Some(data_type) = inferred.get(field.name().as_str())
            && field.data_type() != *data_type
        {
            field_datatype_delta.push(cast_to_registered(field));
        }
    }
    field_datatype_delta
}

/// Apply `fields` to the cached latest schema of `stream_key` and return the
/// cache entry afterwards. `None` when the stream is not cached: its next
/// load reads the rows from the table.
pub async fn apply_registered_fields(stream_key: &str, fields: &[Field]) -> Option<SchemaCache> {
    loop {
        let current = STREAM_SCHEMAS_LATEST
            .read()
            .await
            .get(stream_key)
            .cloned()?;
        let Some(schema) = overlay_fields(current.schema(), fields) else {
            return Some(current);
        };
        // built outside the lock every request and query reads through
        let updated = SchemaCache::new(schema);
        let mut cache = STREAM_SCHEMAS_LATEST.write().await;
        match cache.get(stream_key) {
            Some(latest) if Arc::ptr_eq(latest.schema(), current.schema()) => {
                cache.insert(stream_key.to_string(), updated.clone());
                return Some(updated);
            }
            // replaced meanwhile: apply the fields to the newer entry
            Some(_) => continue,
            None => return None,
        }
    }
}

/// Tell the other nodes about fields committed to `schema_fields`. A lost
/// event only delays them: every node also re-reads recently updated rows.
async fn publish_registered_fields(stream_key: &str, fields: &[Field]) {
    if get_config().common.local_mode {
        return;
    }
    let value = match json::to_vec(fields) {
        Ok(value) => value,
        Err(e) => {
            log::error!(
                "[SCHEMA_FIELDS] stream {stream_key}: cannot serialize the event for {} registered fields: {e}",
                fields.len()
            );
            return;
        }
    };
    let key = format!("{FIELDS_EVENT_PREFIX}{stream_key}");
    if let Err(e) = crate::coordinator::events::put_event(&key, None, Some(value.into())).await {
        log::error!(
            "[SCHEMA_FIELDS] stream {stream_key}: the event for {} registered fields was not published: {e}",
            fields.len()
        );
    }
}

/// `field` marked for the ingest cast: values of another type are cast to
/// the registered type instead of changing it.
fn cast_to_registered(field: &Field) -> Field {
    let mut metadata = field.metadata().clone();
    metadata.insert("zo_cast".to_owned(), true.to_string());
    field.clone().with_metadata(metadata)
}

/// Merge `inferred` into the schema of an existing stream through
/// `schema_fields`: new fields become rows, and unless
/// `pin_existing_types` a field whose type widens to the inferred one is
/// re-typed in its row. Same result as the merge of the `meta` value, except
/// that a widening no longer starts a new schema version there.
///
/// `None` when the stream has no schema yet: the caller creates it in `meta`.
async fn merge_registered_fields(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
    inferred: &Schema,
    pin_existing_types: bool,
) -> Result<Option<(Schema, Vec<Field>)>> {
    let cached = get_cache(org_id, stream_name, stream_type).await?;
    if cached.is_empty() && cached.schema().metadata().is_empty() {
        return Ok(None);
    }
    let mut field_datatype_delta = Vec::new();
    let mut candidates = Vec::new();
    for field in inferred.fields() {
        match cached.field_with_name(field.name()) {
            None => candidates.push(fields::Candidate {
                insert: field.as_ref().clone(),
                wanted: field.as_ref().clone(),
            }),
            Some(existing) if existing.data_type() == field.data_type() => {}
            Some(existing)
                if !pin_existing_types
                    && is_widening_conversion(existing.data_type(), field.data_type()) =>
            {
                candidates.push(fields::Candidate {
                    insert: existing.as_ref().clone(),
                    wanted: field.as_ref().clone(),
                })
            }
            Some(existing) => field_datatype_delta.push(cast_to_registered(existing)),
        }
    }
    if candidates.is_empty() {
        return Ok(Some((
            cached.schema().as_ref().clone(),
            field_datatype_delta,
        )));
    }

    let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
    let (registered, changed) =
        fields::register(&stream_key, &candidates, !pin_existing_types).await?;
    let mut after = Vec::with_capacity(registered.len());
    for (candidate, registered) in candidates.iter().zip(registered) {
        let wanted = candidate.wanted.data_type();
        if registered.before.data_type() != wanted {
            // the row existed with another type: the field was either
            // widened to the inferred type or the data is cast to its type
            if registered.after.data_type() == wanted {
                field_datatype_delta.push(candidate.wanted.clone());
            } else {
                field_datatype_delta.push(cast_to_registered(&registered.after));
            }
        }
        after.push(registered.after);
    }
    let schema = match apply_registered_fields(&stream_key, &after).await {
        Some(cache) => cache.schema().as_ref().clone(),
        // dropped from the cache meanwhile (stream deleted on this node)
        None => overlay_fields(cached.schema(), &after)
            .unwrap_or_else(|| cached.schema().as_ref().clone()),
    };
    if changed {
        publish_registered_fields(&stream_key, &after).await;
    }
    Ok(Some((schema, field_datatype_delta)))
}

#[tracing::instrument(name = "infra:schema:get_versions", skip_all)]
pub async fn get_versions(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
    time_range: Option<(i64, i64)>,
) -> Result<Vec<Schema>> {
    let key = mk_key(org_id, stream_type, stream_name);
    let cache_key = key.strip_prefix(SCHEMA_KEY).unwrap();

    let (min_ts, max_ts) = time_range.unwrap_or_default();
    let mut last_schema_index = None;
    let r = STREAM_SCHEMAS.read().await;
    if let Some(versions) = r.get(cache_key) {
        let mut schemas = Vec::new();

        for (index, (start_dt, data)) in versions.iter().enumerate() {
            if *start_dt >= min_ts && (max_ts == 0 || *start_dt <= max_ts) {
                schemas.push(data.clone());
                if last_schema_index.is_none() {
                    last_schema_index = Some(index);
                }
            }
        }

        if let Some(last_index) = last_schema_index {
            if last_index > 0
                && let Some((_, data)) = versions.get(last_index - 1)
            {
                // older version of schema before start_dt should be added in start
                schemas.insert(0, data.clone());
            }
        } else {
            // this is latest version of schema hence added in end
            schemas.push(versions.last().unwrap().1.clone());
        }

        return Ok(schemas);
    }
    drop(r);

    log::warn!("get_versions: cache missing and get from db for key: {cache_key}");

    let db = infra_db::get_db().await;
    let ret = match db.get(&key).await {
        Err(e) => {
            if let Error::DbError(DbError::KeyNotExists(_)) = e {
                vec![]
            } else {
                return Err(Error::Message(format!(
                    "Error getting schema versions: {e}",
                )));
            }
        }
        Ok(v) => {
            let schemas: Result<Vec<Schema>> = json::from_slice(&v).map_err(|e| e.into());
            if let Ok(schemas) = schemas {
                schemas
            } else {
                vec![json::from_slice(&v)?]
            }
        }
    };
    if ret.is_empty() {
        return Ok(vec![]);
    }

    log::warn!("get_versions: got from db and cache for key: {cache_key}");

    // cache the latest versions
    let latest_schema = ret.last().cloned().unwrap();
    let start_dt = unwrap_stream_start_dt(&latest_schema).unwrap_or(now_micros());
    let schema_versions = vec![(start_dt, latest_schema)];
    let mut w = STREAM_SCHEMAS.write().await;
    w.entry(cache_key.to_string())
        .and_modify(|existing_vec| {
            existing_vec.retain(|(v, _)| schema_versions.iter().all(|(v1, _)| v1 != v));
            existing_vec.extend(schema_versions.clone())
        })
        .or_insert(schema_versions);
    drop(w);

    Ok(ret)
}

pub async fn get_settings(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
) -> Option<StreamSettings> {
    let key = format!("{org_id}/{stream_type}/{stream_name}");

    // Try to get from read lock first
    if let Some(settings) = get_stream_settings_atomic(&key) {
        return Some(settings);
    }

    // Get from DB without holding any locks
    let settings = get(org_id, stream_name, stream_type)
        .await
        .ok()
        .as_ref()
        .and_then(unwrap_stream_settings);

    // Only acquire write lock if we have settings to update
    if let Some(ref s) = settings {
        // Check cache again before updating as another thread might updated while we reading DB
        let mut w = STREAM_SETTINGS.write().await;
        if !w.contains_key(&key) {
            w.insert(key, s.clone());
        }
        set_stream_settings_atomic(w.clone());
        drop(w);
    }

    settings
}

pub async fn get_flatten_level(org_id: &str, stream_name: &str, stream_type: StreamType) -> u32 {
    if let Some(settings) = get_settings(org_id, stream_name, stream_type).await
        && let Some(level) = settings.flatten_level
        && level > 0
    {
        return level as u32;
    }
    get_config().limit.ingest_flatten_level
}

pub async fn get_is_llm_stream(org_id: &str, stream_name: &str, stream_type: StreamType) -> bool {
    if let Some(settings) = get_settings(org_id, stream_name, stream_type).await {
        return settings.is_llm_stream;
    }
    false
}

pub fn unwrap_stream_settings(schema: &Schema) -> Option<StreamSettings> {
    if schema.metadata().is_empty() {
        return None;
    }
    schema
        .metadata()
        .get("settings")
        .map(|v| StreamSettings::from(v.as_str()))
}

pub fn unwrap_stream_created_at(schema: &Schema) -> Option<i64> {
    schema
        .metadata()
        .get("created_at")
        .and_then(|v| v.parse().ok())
}

pub fn unwrap_stream_start_dt(schema: &Schema) -> Option<i64> {
    schema
        .metadata()
        .get("start_dt")
        .and_then(|v| v.parse().ok())
}

pub fn unwrap_stream_is_derived(schema: &Schema) -> Option<bool> {
    schema
        .metadata()
        .get("is_derived")
        .and_then(|v| v.parse().ok())
}

pub fn get_partition_time_level(stream_type: StreamType) -> PartitionTimeLevel {
    match stream_type {
        // file retention is always hourly for logs, metrics, and traces
        StreamType::Logs | StreamType::Metrics | StreamType::Traces => PartitionTimeLevel::Hourly,
        // for file list dump streams, we want to compact by daily
        StreamType::Filelist => PartitionTimeLevel::Daily,
        _ => PartitionTimeLevel::default(),
    }
}

pub fn get_stream_setting_fts_fields(settings: &Option<StreamSettings>) -> Vec<String> {
    let default_fields = SQL_FULL_TEXT_SEARCH_FIELDS.clone();
    match settings {
        Some(settings) => {
            let mut fields = settings.full_text_search_keys.clone();
            fields.extend(default_fields);
            fields.sort();
            fields.dedup();
            fields
        }
        None => default_fields,
    }
}

/// String-family fields in `schema` that the `.vix` all-fields index
/// term-indexes: every Utf8/LargeUtf8/Utf8View column except the internal
/// `_timestamp`/`_o2_id`/`_original` columns.
pub fn get_schema_index_fields(schema: &Schema) -> Vec<String> {
    schema
        .fields()
        .iter()
        .filter(|f| {
            matches!(
                f.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) && f.name() != TIMESTAMP_COL_NAME
                && f.name() != ID_COL_NAME
                && f.name() != ORIGINAL_DATA_COL_NAME
        })
        .map(|f| f.name().clone())
        .collect()
}

pub fn get_stream_setting_bloom_filter_fields(settings: &Option<StreamSettings>) -> Vec<String> {
    let default_fields = BLOOM_FILTER_DEFAULT_FIELDS.clone();
    match settings {
        Some(settings) => {
            let mut fields = settings.bloom_filter_fields.clone();
            fields.extend(default_fields);
            fields.sort();
            fields.dedup();
            fields
        }
        None => default_fields,
    }
}

pub async fn merge(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
    schema: &Schema,
    min_ts: Option<i64>,
) -> Result<Option<(Schema, Vec<Field>)>> {
    merge_with_policy(org_id, stream_name, stream_type, schema, min_ts, false).await
}

/// Watched/CAS schema merge used by canonical ingestion. Existing field types
/// are immutable; only absent fields are appended. Consequently the first
/// successful registration wins concurrent new-field races.
pub async fn merge_pinned(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
    schema: &Schema,
    min_ts: Option<i64>,
) -> Result<Option<(Schema, Vec<Field>)>> {
    merge_with_policy(org_id, stream_name, stream_type, schema, min_ts, true).await
}

async fn merge_with_policy(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
    schema: &Schema,
    min_ts: Option<i64>,
    pin_existing_types: bool,
) -> Result<Option<(Schema, Vec<Field>)>> {
    let stream_name = stream_name.trim();
    if stream_name.is_empty() {
        return Ok(None);
    }
    if get_config().common.schema_field_registry
        && let Some(merged) =
            merge_registered_fields(org_id, stream_name, stream_type, schema, pin_existing_types)
                .await?
    {
        return Ok(Some(merged));
    }
    let start_dt = min_ts;
    let key = mk_key(org_id, stream_type, stream_name);
    let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
    let inferred_schema = schema.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let db = infra_db::get_db().await;
    db.get_for_update(
        &key.clone(),
        infra_db::NEED_WATCH,
        None,
        Box::new(move |value| {
            match value {
                None => Ok(Some((
                    None,
                    Some((
                        key,
                        json::to_vec(&vec![{
                            // there is no schema, just set the new schema
                            let schema_metadata = inferred_schema.metadata();
                            let inferred_schema = if schema_metadata.contains_key("created_at")
                                && schema_metadata.contains_key("start_dt")
                            {
                                inferred_schema
                            } else {
                                let start_dt =
                                    start_dt.unwrap_or_else(|| Utc::now().timestamp_micros());
                                let mut schema_metadata = inferred_schema.metadata().clone();
                                if !schema_metadata.contains_key("created_at") {
                                    schema_metadata
                                        .insert("created_at".to_string(), start_dt.to_string());
                                }
                                if !schema_metadata.contains_key("start_dt") {
                                    schema_metadata
                                        .insert("start_dt".to_string(), start_dt.to_string());
                                }
                                inferred_schema.with_metadata(schema_metadata)
                            };
                            tx.send(Some((inferred_schema.clone(), vec![]))).unwrap();
                            inferred_schema
                        }])
                        .unwrap()
                        .into(),
                        start_dt,
                    )),
                ))),
                Some(value) => {
                    // there is schema, merge the schema
                    // parse latest schema
                    let mut schemas: Vec<Schema> = json::from_slice(&value)?;
                    let latest_schema = match schemas.last_mut() {
                        Some(s) => s,
                        None => {
                            return Err(Error::Message(format!(
                                "Error parsing latest schema for schema: {key}"
                            )));
                        }
                    };
                    // merge schema
                    let (is_schema_changed, field_datatype_delta, merged_fields) =
                        if pin_existing_types {
                            get_merge_schema_changes_pinned(latest_schema, &inferred_schema)
                        } else {
                            get_merge_schema_changes(latest_schema, &inferred_schema)
                        };

                    if !is_schema_changed {
                        tx.send(Some((latest_schema.clone(), field_datatype_delta)))
                            .unwrap();
                        return Ok(None); // no change, return
                    }
                    let metadata = latest_schema.metadata().clone();
                    let final_schema = Schema::new(merged_fields).with_metadata(metadata);

                    // Casting of data to existing schema isnt new version, we remove records
                    // with zo_cast metadata
                    let schema_version_changes = field_datatype_delta
                        .iter()
                        .filter(|f| f.metadata().get("zo_cast").is_none())
                        .collect::<Vec<_>>();
                    let need_new_version = !schema_version_changes.is_empty();

                    if need_new_version && let Some(start_dt) = start_dt {
                        // update old version end_dt
                        let mut metadata = latest_schema.metadata().clone();
                        metadata.insert("end_dt".to_string(), start_dt.to_string());
                        let prev_schema = vec![latest_schema.clone().with_metadata(metadata)];
                        let mut new_metadata = latest_schema.metadata().clone();
                        new_metadata.insert("start_dt".to_string(), start_dt.to_string());
                        let new_schema = vec![final_schema.clone().with_metadata(new_metadata)];
                        tx.send(Some((final_schema, field_datatype_delta))).unwrap();
                        Ok(Some((
                            Some(json::to_vec(&prev_schema).unwrap().into()),
                            Some((
                                key,
                                json::to_vec(&new_schema).unwrap().into(),
                                Some(start_dt),
                            )),
                        )))
                    } else {
                        // just update the latest schema
                        tx.send(Some((final_schema.clone(), field_datatype_delta)))
                            .unwrap();
                        Ok(Some((
                            Some(json::to_vec(&vec![final_schema]).unwrap().into()),
                            None,
                        )))
                    }
                }
            }
        }),
    )
    .await?;
    let Some((merged, field_datatype_delta)) =
        rx.await.map_err(|e| Error::Message(e.to_string()))?
    else {
        return Ok(None);
    };
    // the closure merged the `meta` value alone: the stream's rows stay part
    // of the schema the caller caches, and decide what it casts
    let registered = fields::list_stream(&stream_key).await?;
    let Some(effective) = overlay_fields(&merged, &registered) else {
        return Ok(Some((merged, field_datatype_delta)));
    };
    let field_datatype_delta =
        casts_with_registered_fields(&effective, &registered, schema, field_datatype_delta);
    Ok(Some((effective, field_datatype_delta)))
}

pub fn get_merge_schema_changes_pinned(
    schema: &Schema,
    inferred_schema: &Schema,
) -> (bool, Vec<Field>, Vec<Field>) {
    let mut is_schema_changed = false;
    let mut field_datatype_delta = Vec::new();
    let mut merged_fields = schema.fields().iter().collect::<Vec<_>>();
    let mut fields_by_name = hashbrown::HashMap::with_capacity(merged_fields.len());
    for (index, field) in merged_fields.iter().enumerate() {
        fields_by_name.insert(field.name(), index);
    }

    for candidate in &inferred_schema.fields {
        match fields_by_name.get(candidate.name()) {
            None => {
                is_schema_changed = true;
                merged_fields.push(candidate);
                fields_by_name.insert(candidate.name(), merged_fields.len() - 1);
            }
            Some(index) => {
                let existing = &merged_fields[*index];
                if existing.data_type() != candidate.data_type() {
                    let mut metadata = existing.metadata().clone();
                    metadata.insert("zo_cast".to_owned(), true.to_string());
                    field_datatype_delta.push(existing.as_ref().clone().with_metadata(metadata));
                }
            }
        }
    }

    if !is_schema_changed {
        (false, field_datatype_delta, Vec::new())
    } else {
        let mut fields = merged_fields
            .into_iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        fields.sort_by(|left, right| left.name().cmp(right.name()));
        (true, field_datatype_delta, fields)
    }
}

pub async fn update_setting(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
    metadata: std::collections::HashMap<String, String>,
) -> Result<()> {
    let stream_name = stream_name.trim();
    if stream_name.is_empty() {
        return Ok(());
    }
    let key = mk_key(org_id, stream_type, stream_name);
    let db = infra_db::get_db().await;
    db.get_for_update(
        &key.clone(),
        infra_db::NEED_WATCH,
        None,
        Box::new(move |value| {
            let (latest_schema, not_exists) = match value {
                None => (Schema::empty(), true),
                Some(value) => {
                    let mut schemas: Vec<Schema> = json::from_slice(&value)?;
                    if schemas.is_empty() {
                        (Schema::empty(), false)
                    } else {
                        (schemas.remove(schemas.len() - 1), false)
                    }
                }
            };
            let mut schema_metadata = latest_schema.metadata().clone();
            for (k, v) in metadata.iter() {
                schema_metadata.insert(k.clone(), v.clone());
            }
            let start_dt = match schema_metadata.get("created_at") {
                Some(v) => v.parse().unwrap(),
                None => Utc::now().timestamp_micros(),
            };
            if !schema_metadata.contains_key("created_at") {
                schema_metadata.insert("created_at".to_string(), start_dt.to_string());
            }
            if !schema_metadata.contains_key("start_dt") {
                schema_metadata.insert("start_dt".to_string(), start_dt.to_string());
            }
            let new_schema = vec![latest_schema.with_metadata(schema_metadata)];
            if not_exists {
                Ok(Some((
                    None,
                    Some((
                        key,
                        json::to_vec(&new_schema).unwrap().into(),
                        Some(start_dt),
                    )),
                )))
            } else {
                Ok(Some((
                    Some(json::to_vec(&new_schema).unwrap().into()),
                    None,
                )))
            }
        }),
    )
    .await?;

    Ok(())
}

pub async fn delete_fields(
    org_id: &str,
    stream_name: &str,
    stream_type: StreamType,
    deleted_fields: Vec<String>,
) -> Result<()> {
    let key = mk_key(org_id, stream_type, stream_name);
    // rows first: the event of the `meta` update below makes every node
    // reload the stream, and that reload must not find them
    fields::delete(
        &format!("{org_id}/{stream_type}/{stream_name}"),
        &deleted_fields,
    )
    .await?;
    let db = infra_db::get_db().await;
    db.get_for_update(
        &key.clone(),
        infra_db::NEED_WATCH,
        None,
        Box::new(move |value| {
            let Some(value) = value else {
                return Ok(None);
            };
            let mut schemas: Vec<Schema> = json::from_slice(&value)?;
            let latest_schema = if schemas.is_empty() {
                return Ok(None);
            } else {
                schemas.remove(schemas.len() - 1)
            };
            let start_dt = Utc::now().timestamp_micros();
            // update previous version schema
            let mut latest_metadata = latest_schema.metadata().clone();
            latest_metadata.insert("end_dt".to_string(), start_dt.to_string());
            let prev_schema = vec![latest_schema.clone().with_metadata(latest_metadata)];
            // new version schema
            let mut new_metadata = latest_schema.metadata().clone();
            new_metadata.insert("start_dt".to_string(), start_dt.to_string());
            let fields = latest_schema
                .fields()
                .iter()
                .filter_map(|f| {
                    if deleted_fields.contains(&f.name().to_string()) {
                        None
                    } else {
                        Some(f.clone())
                    }
                })
                .collect::<Vec<_>>();

            let settings = unwrap_stream_settings(&latest_schema).unwrap_or_default();

            new_metadata.insert("settings".to_string(), json::to_string(&settings).unwrap());
            let new_schema = vec![Schema::new_with_metadata(fields, new_metadata)];
            Ok(Some((
                Some(json::to_vec(&prev_schema).unwrap().into()),
                Some((
                    key,
                    json::to_vec(&new_schema).unwrap().into(),
                    Some(start_dt),
                )),
            )))
        }),
    )
    .await?;

    Ok(())
}

pub async fn delete(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    start_dt: Option<i64>,
) -> Result<()> {
    let key = format!("{SCHEMA_KEY}{org_id}/{stream_type}/{stream_name}");
    if start_dt.is_none() {
        // the whole stream goes: a stream created later under the same name
        // must not inherit these fields
        fields::delete_stream(&format!("{org_id}/{stream_type}/{stream_name}")).await?;
    }
    let db = infra_db::get_db().await;
    match db.delete(&key, false, infra_db::NEED_WATCH, start_dt).await {
        Ok(_) => {}
        Err(e) => {
            log::error!("Error deleting schema: {e}");
            return Err(Error::Message(format!("Error deleting schema: {e}")));
        }
    }
    Ok(())
}

pub fn get_merge_schema_changes(
    schema: &Schema,
    inferred_schema: &Schema,
) -> (bool, Vec<Field>, Vec<Field>) {
    let mut is_schema_changed = false;
    let mut field_datatype_delta: Vec<_> = vec![];

    let mut merged_fields = schema.fields().iter().collect::<Vec<_>>();
    let mut merged_fields_chk = hashbrown::HashMap::with_capacity(merged_fields.len());
    for (i, f) in merged_fields.iter().enumerate() {
        merged_fields_chk.insert(f.name(), i);
    }

    for item in inferred_schema.fields.iter() {
        let item_name = item.name();
        let item_data_type = item.data_type();

        match merged_fields_chk.get(item_name) {
            None => {
                is_schema_changed = true;
                merged_fields.push(item);
                merged_fields_chk.insert(item_name, merged_fields.len() - 1);
            }
            Some(idx) => {
                let existing_field = &merged_fields[*idx];
                if existing_field.data_type() != item_data_type {
                    if is_widening_conversion(existing_field.data_type(), item_data_type) {
                        is_schema_changed = true;
                        merged_fields[*idx] = item;
                        field_datatype_delta.push((**item).clone());
                    } else {
                        let mut meta = existing_field.metadata().clone();
                        meta.insert("zo_cast".to_owned(), true.to_string());
                        field_datatype_delta
                            .push(existing_field.as_ref().clone().with_metadata(meta));
                    }
                }
            }
        }
    }
    if !is_schema_changed {
        (false, field_datatype_delta, vec![])
    } else {
        let mut merged_fields = merged_fields
            .into_iter()
            .map(|f| f.as_ref().clone())
            .collect::<Vec<_>>();
        merged_fields.sort_by(|a, b| a.name().cmp(b.name()));
        (true, field_datatype_delta, merged_fields)
    }
}

/// A stream schema with its by-name index. Every part is shared, so a clone
/// costs a few reference counts whatever the width of the schema: each ingest
/// request and each query takes one from `STREAM_SCHEMAS_LATEST`.
#[derive(Clone, Debug, Serialize)]
pub struct SchemaCache {
    schema: SchemaRef,
    fields_map: Arc<HashMap<String, usize>>,
    #[serde(skip)]
    canonical_plan: Arc<[CanonicalType]>,
    hash_key: String,
    /// See [`SchemaCache::fields_hash_key`].
    #[serde(skip)]
    fields_hash_key: Arc<OnceLock<String>>,
    is_derived: bool,
}

/// Compact JSON-ingest operation aligned with `SchemaCache::schema.fields()`.
/// It avoids cloning `Field`s or walking a stream's full schema per record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CanonicalType {
    Boolean,
    Signed(u8),
    Unsigned(u8),
    Float(u8),
    String,
    Unsupported,
}

impl CanonicalType {
    fn from_data_type(data_type: &DataType) -> Self {
        match data_type {
            DataType::Boolean => Self::Boolean,
            DataType::Int8 => Self::Signed(8),
            DataType::Int16 => Self::Signed(16),
            DataType::Int32 => Self::Signed(32),
            DataType::Int64 => Self::Signed(64),
            DataType::UInt8 => Self::Unsigned(8),
            DataType::UInt16 => Self::Unsigned(16),
            DataType::UInt32 => Self::Unsigned(32),
            DataType::UInt64 => Self::Unsigned(64),
            DataType::Float16 => Self::Float(16),
            DataType::Float32 => Self::Float(32),
            DataType::Float64 => Self::Float(64),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Self::String,
            DataType::Dictionary(_, value_type) => Self::from_data_type(value_type),
            _ => Self::Unsupported,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Signed(_) => "signed_integer",
            Self::Unsigned(_) => "unsigned_integer",
            Self::Float(_) => "float",
            Self::String => "string",
            Self::Unsupported => "unsupported",
        }
    }
}

impl SchemaCache {
    pub fn new(schema: Schema) -> Self {
        Self::new_from_arc(Arc::new(schema))
    }

    pub fn new_from_arc(schema: Arc<Schema>) -> Self {
        let hash_key = schema.hash_key();
        let fields_map = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().to_owned(), i))
            .collect::<HashMap<_, _>>();
        let canonical_plan = schema
            .fields()
            .iter()
            .map(|field| CanonicalType::from_data_type(field.data_type()))
            .collect::<Vec<_>>()
            .into();
        Self {
            schema,
            fields_map: Arc::new(fields_map),
            canonical_plan,
            hash_key,
            fields_hash_key: Arc::new(OnceLock::new()),
            is_derived: false,
        }
    }

    pub fn hash_key(&self) -> &str {
        &self.hash_key
    }

    /// `hash_key()` of the schema without its metadata: the key ingest files
    /// a stream's records under. Hashing walks every field, so the value is
    /// computed on first use and shared with every clone of this cache entry.
    pub fn fields_hash_key(&self) -> &str {
        self.fields_hash_key
            .get_or_init(|| Schema::new(self.schema.fields().clone()).hash_key())
    }

    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    pub fn fields_map(&self) -> &HashMap<String, usize> {
        &self.fields_map
    }

    pub fn contains_field(&self, field_name: &str) -> bool {
        self.fields_map.contains_key(field_name)
    }

    pub fn field_with_name(&self, field_name: &str) -> Option<&FieldRef> {
        self.fields_map
            .get(field_name)
            .and_then(|i| self.schema.fields().get(*i))
    }

    pub fn canonical_type(&self, field_name: &str) -> Option<CanonicalType> {
        self.fields_map
            .get(field_name)
            .and_then(|index| self.canonical_plan.get(*index))
            .copied()
    }

    pub fn size(&self) -> usize {
        let mut size = std::mem::size_of::<SchemaRef>() + self.schema.size();
        size += std::mem::size_of::<HashMap<String, usize>>();
        for key in self.fields_map.keys() {
            size += std::mem::size_of::<String>() + key.len();
            size += std::mem::size_of::<usize>();
        }
        size += std::mem::size_of::<String>() + self.hash_key.len();
        size += std::mem::size_of::<CanonicalType>() * self.canonical_plan.len();
        size
    }

    pub fn is_empty(&self) -> bool {
        self.fields_map.is_empty()
    }
}

impl MemorySize for SchemaCache {
    fn mem_size(&self) -> usize {
        std::mem::size_of::<SchemaCache>()
            + self.schema.size()
            + self.fields_map.mem_size()
            + self.hash_key.mem_size()
            + std::mem::size_of::<CanonicalType>() * self.canonical_plan.len()
    }
}

pub fn is_widening_conversion(from: &DataType, to: &DataType) -> bool {
    let allowed_type = match from {
        DataType::Boolean => vec![
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
        ],
        DataType::Int8 => vec![
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
        ],
        DataType::Int16 => vec![
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Int32,
            DataType::Int64,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
        ],
        DataType::Int32 => vec![
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Int64,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float32,
            DataType::Float64,
        ],
        DataType::Int64 => vec![
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::UInt64,
            DataType::Float64,
        ],
        DataType::UInt8 => vec![
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
        ],
        DataType::UInt16 => vec![
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::UInt32,
            DataType::UInt64,
        ],
        DataType::UInt32 => vec![DataType::Utf8, DataType::LargeUtf8, DataType::UInt64],
        DataType::UInt64 => vec![DataType::Utf8, DataType::LargeUtf8],
        DataType::Float16 => vec![
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Float32,
            DataType::Float64,
        ],
        DataType::Float32 => vec![DataType::Utf8, DataType::LargeUtf8, DataType::Float64],
        DataType::Float64 => vec![DataType::Utf8, DataType::LargeUtf8],
        DataType::Utf8 => vec![DataType::LargeUtf8],
        DataType::LargeUtf8 => vec![DataType::LargeUtf8],
        _ => vec![DataType::Utf8],
    };
    allowed_type.contains(to)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_merge_keeps_existing_type_and_appends_new_fields() {
        let existing = Schema::new(vec![Field::new("value", DataType::Int64, true)]);
        let candidate = Schema::new(vec![
            Field::new("value", DataType::Utf8, true),
            Field::new("new", DataType::Boolean, true),
        ]);

        let (changed, delta, merged) = get_merge_schema_changes_pinned(&existing, &candidate);
        assert!(changed);
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].data_type(), &DataType::Int64);
        assert_eq!(
            delta[0].metadata().get("zo_cast").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            merged
                .iter()
                .find(|field| field.name() == "value")
                .unwrap()
                .data_type(),
            &DataType::Int64
        );
        assert_eq!(
            merged
                .iter()
                .find(|field| field.name() == "new")
                .unwrap()
                .data_type(),
            &DataType::Boolean
        );
    }

    #[test]
    fn schema_cache_canonical_plan_is_index_aligned() {
        let cache = SchemaCache::new(Schema::new(vec![
            Field::new("text", DataType::Utf8View, true),
            Field::new("small", DataType::Int16, true),
            Field::new(
                "nested",
                DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "dictionary",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
        ]));
        assert_eq!(cache.canonical_type("text"), Some(CanonicalType::String));
        assert_eq!(
            cache.canonical_type("small"),
            Some(CanonicalType::Signed(16))
        );
        assert_eq!(
            cache.canonical_type("nested"),
            Some(CanonicalType::Unsupported)
        );
        assert_eq!(
            cache.canonical_type("dictionary"),
            Some(CanonicalType::String)
        );
        assert_eq!(cache.canonical_type("missing"), None);
    }

    #[test]
    fn test_is_widening_conversion() {
        assert!(is_widening_conversion(&DataType::Int8, &DataType::Int32));
    }

    #[test]
    fn test_get_stream_setting_fts_fields() {
        let schema = Schema::new(vec![Field::new("f.c", DataType::Int32, false)]);
        let settings = unwrap_stream_settings(&schema);
        let res = get_stream_setting_fts_fields(&settings);
        assert!(!res.is_empty());
    }

    #[test]
    fn test_mk_key() {
        let key = mk_key("test_org", StreamType::Logs, "test_stream");
        assert_eq!(key, "/schema/test_org/logs/test_stream");

        let key = mk_key("org123", StreamType::Metrics, "metrics_stream");
        assert_eq!(key, "/schema/org123/metrics/metrics_stream");

        let key = mk_key("org_id", StreamType::Traces, "trace_data");
        assert_eq!(key, "/schema/org_id/traces/trace_data");
    }

    #[test]
    fn test_unwrap_stream_settings() {
        // Test with empty metadata
        let schema = Schema::new(vec![Field::new("field1", DataType::Int32, false)]);
        let settings = unwrap_stream_settings(&schema);
        assert!(settings.is_none());

        // Test with settings in metadata
        let mut metadata = HashMap::new();
        let stream_settings = StreamSettings::default();
        metadata.insert(
            "settings".to_string(),
            json::to_string(&stream_settings).unwrap(),
        );
        let schema =
            Schema::new(vec![Field::new("field1", DataType::Int32, false)]).with_metadata(metadata);
        let settings = unwrap_stream_settings(&schema);
        assert!(settings.is_some());
    }

    #[test]
    fn test_unwrap_stream_created_at() {
        // Test with created_at in metadata
        let mut metadata = HashMap::new();
        metadata.insert("created_at".to_string(), "1234567890".to_string());
        let schema =
            Schema::new(vec![Field::new("field1", DataType::Int32, false)]).with_metadata(metadata);
        let created_at = unwrap_stream_created_at(&schema);
        assert_eq!(created_at, Some(1234567890));

        // Test without created_at
        let schema = Schema::new(vec![Field::new("field1", DataType::Int32, false)]);
        let created_at = unwrap_stream_created_at(&schema);
        assert!(created_at.is_none());

        // Test with invalid created_at
        let mut metadata = HashMap::new();
        metadata.insert("created_at".to_string(), "invalid".to_string());
        let schema =
            Schema::new(vec![Field::new("field1", DataType::Int32, false)]).with_metadata(metadata);
        let created_at = unwrap_stream_created_at(&schema);
        assert!(created_at.is_none());
    }

    #[test]
    fn test_unwrap_stream_start_dt() {
        // Test with start_dt in metadata
        let mut metadata = HashMap::new();
        metadata.insert("start_dt".to_string(), "9876543210".to_string());
        let schema =
            Schema::new(vec![Field::new("field1", DataType::Int32, false)]).with_metadata(metadata);
        let start_dt = unwrap_stream_start_dt(&schema);
        assert_eq!(start_dt, Some(9876543210));

        // Test without start_dt
        let schema = Schema::new(vec![Field::new("field1", DataType::Int32, false)]);
        let start_dt = unwrap_stream_start_dt(&schema);
        assert!(start_dt.is_none());
    }

    #[test]
    fn test_unwrap_stream_is_derived() {
        // Test with is_derived = true
        let mut metadata = HashMap::new();
        metadata.insert("is_derived".to_string(), "true".to_string());
        let schema =
            Schema::new(vec![Field::new("field1", DataType::Int32, false)]).with_metadata(metadata);
        let is_derived = unwrap_stream_is_derived(&schema);
        assert_eq!(is_derived, Some(true));

        // Test with is_derived = false
        let mut metadata = HashMap::new();
        metadata.insert("is_derived".to_string(), "false".to_string());
        let schema =
            Schema::new(vec![Field::new("field1", DataType::Int32, false)]).with_metadata(metadata);
        let is_derived = unwrap_stream_is_derived(&schema);
        assert_eq!(is_derived, Some(false));

        // Test without is_derived
        let schema = Schema::new(vec![Field::new("field1", DataType::Int32, false)]);
        let is_derived = unwrap_stream_is_derived(&schema);
        assert!(is_derived.is_none());
    }

    #[test]
    fn test_get_partition_time_level() {
        // Test with specific level
        let level = get_partition_time_level(StreamType::Logs);
        assert_eq!(level, PartitionTimeLevel::Hourly);

        // Traces also always hourly
        let level = get_partition_time_level(StreamType::Traces);
        assert_eq!(level, PartitionTimeLevel::Hourly);

        // Metrics also always hourly
        let level = get_partition_time_level(StreamType::Metrics);
        assert_eq!(level, PartitionTimeLevel::Hourly);

        // Test Filelist stream type
        let level = get_partition_time_level(StreamType::Filelist);
        assert_eq!(level, PartitionTimeLevel::Daily);
    }

    #[test]
    fn test_get_stream_setting_fts_fields_with_settings() {
        // Test with custom FTS fields
        let mut settings = StreamSettings::default();
        settings.full_text_search_keys = vec!["custom_field".to_string()];

        let fields = get_stream_setting_fts_fields(&Some(settings));
        assert!(fields.contains(&"custom_field".to_string()));
        // internal columns are never injected anymore
        assert!(!fields.contains(&ORIGINAL_DATA_COL_NAME.to_string()));

        // Verify no duplicates
        let unique_count = fields.iter().collect::<hashbrown::HashSet<_>>().len();
        assert_eq!(unique_count, fields.len());
    }

    #[test]
    fn test_get_schema_index_fields() {
        let schema = Schema::new(vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new(ID_COL_NAME, DataType::Utf8, true),
            Field::new(ORIGINAL_DATA_COL_NAME, DataType::Utf8, true),
            Field::new("service_name", DataType::Utf8, true),
            Field::new("message", DataType::Utf8View, true),
            Field::new("code", DataType::Int64, true),
        ]);
        let fields = get_schema_index_fields(&schema);
        assert_eq!(
            fields,
            vec!["service_name".to_string(), "message".to_string()]
        );
    }

    #[test]
    fn test_get_stream_setting_bloom_filter_fields() {
        // Test with None: returns the configured default fields (empty unless
        // ZO_FEATURE_BLOOM_FILTER_EXTRA_FIELDS is set)
        let fields = get_stream_setting_bloom_filter_fields(&None);
        assert_eq!(fields, BLOOM_FILTER_DEFAULT_FIELDS.clone());

        // Test with custom bloom filter fields
        let mut settings = StreamSettings::default();
        settings.bloom_filter_fields = vec!["bloom_field".to_string()];
        let fields = get_stream_setting_bloom_filter_fields(&Some(settings));
        assert!(fields.contains(&"bloom_field".to_string()));

        // Verify no duplicates
        let unique_count = fields.iter().collect::<hashbrown::HashSet<_>>().len();
        assert_eq!(unique_count, fields.len());
    }

    #[test]
    fn test_get_merge_schema_changes_no_changes() {
        // Test when schemas are identical
        let schema = Schema::new(vec![
            Field::new("field1", DataType::Int32, false),
            Field::new("field2", DataType::Utf8, false),
        ]);
        let inferred_schema = schema.clone();

        let (is_changed, delta, merged) = get_merge_schema_changes(&schema, &inferred_schema);
        assert!(!is_changed);
        assert!(delta.is_empty());
        assert!(merged.is_empty());
    }

    #[test]
    fn test_get_merge_schema_changes_new_field() {
        // Test when new field is added
        let schema = Schema::new(vec![Field::new("field1", DataType::Int32, false)]);
        let inferred_schema = Schema::new(vec![
            Field::new("field1", DataType::Int32, false),
            Field::new("field2", DataType::Utf8, false),
        ]);

        let (is_changed, delta, merged) = get_merge_schema_changes(&schema, &inferred_schema);
        assert!(is_changed);
        assert!(delta.is_empty()); // No type changes, just new field
        assert_eq!(merged.len(), 2);
    }

    #[test]
    fn test_get_merge_schema_changes_widening_conversion() {
        // Test widening conversion (Int32 -> Int64)
        let schema = Schema::new(vec![Field::new("field1", DataType::Int32, false)]);
        let inferred_schema = Schema::new(vec![Field::new("field1", DataType::Int64, false)]);

        let (is_changed, delta, merged) = get_merge_schema_changes(&schema, &inferred_schema);
        assert!(is_changed);
        assert_eq!(delta.len(), 1);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].data_type(), &DataType::Int64);
    }

    #[test]
    fn test_get_merge_schema_changes_narrowing_conversion() {
        // Test narrowing conversion (Int64 -> Int32) - should add zo_cast
        let schema = Schema::new(vec![Field::new("field1", DataType::Int64, false)]);
        let inferred_schema = Schema::new(vec![Field::new("field1", DataType::Int32, false)]);

        let (is_changed, delta, merged) = get_merge_schema_changes(&schema, &inferred_schema);
        assert!(!is_changed); // No actual schema change
        assert_eq!(delta.len(), 1);
        assert!(delta[0].metadata().contains_key("zo_cast"));
        assert!(merged.is_empty());
    }

    #[test]
    fn test_is_widening_conversion_comprehensive() {
        // Test Boolean conversions
        assert!(is_widening_conversion(&DataType::Boolean, &DataType::Utf8));
        assert!(is_widening_conversion(
            &DataType::Boolean,
            &DataType::LargeUtf8
        ));

        // Test Int8 conversions
        assert!(is_widening_conversion(&DataType::Int8, &DataType::Int16));
        assert!(is_widening_conversion(&DataType::Int8, &DataType::Int32));
        assert!(is_widening_conversion(&DataType::Int8, &DataType::Int64));
        assert!(is_widening_conversion(&DataType::Int8, &DataType::Float32));
        assert!(is_widening_conversion(&DataType::Int8, &DataType::Float64));
        assert!(is_widening_conversion(&DataType::Int8, &DataType::Utf8));

        // Test Int32 conversions
        assert!(is_widening_conversion(&DataType::Int32, &DataType::Int64));
        assert!(is_widening_conversion(&DataType::Int32, &DataType::UInt32));
        assert!(is_widening_conversion(&DataType::Int32, &DataType::UInt64));
        assert!(is_widening_conversion(&DataType::Int32, &DataType::Float64));
        assert!(!is_widening_conversion(&DataType::Int32, &DataType::Int16));

        // Test Float conversions
        assert!(is_widening_conversion(
            &DataType::Float32,
            &DataType::Float64
        ));
        assert!(!is_widening_conversion(
            &DataType::Float64,
            &DataType::Float32
        ));

        // Test UInt conversions
        assert!(is_widening_conversion(&DataType::UInt8, &DataType::UInt16));
        assert!(is_widening_conversion(&DataType::UInt16, &DataType::UInt32));
        assert!(is_widening_conversion(&DataType::UInt32, &DataType::UInt64));
        assert!(!is_widening_conversion(
            &DataType::UInt64,
            &DataType::UInt32
        ));

        // Test Utf8 conversions
        assert!(is_widening_conversion(
            &DataType::Utf8,
            &DataType::LargeUtf8
        ));
        assert!(!is_widening_conversion(
            &DataType::LargeUtf8,
            &DataType::Utf8
        ));
    }

    #[test]
    fn test_schema_cache_new() {
        let schema = Schema::new(vec![
            Field::new("field1", DataType::Int32, false),
            Field::new("field2", DataType::Utf8, false),
        ]);

        let cache = SchemaCache::new(schema.clone());
        assert_eq!(cache.schema().fields().len(), 2);
        assert_eq!(cache.fields_map().len(), 2);
        assert!(!cache.hash_key().is_empty());
    }

    #[test]
    fn test_schema_cache_contains_field() {
        let schema = Schema::new(vec![
            Field::new("field1", DataType::Int32, false),
            Field::new("field2", DataType::Utf8, false),
        ]);

        let cache = SchemaCache::new(schema);
        assert!(cache.contains_field("field1"));
        assert!(cache.contains_field("field2"));
        assert!(!cache.contains_field("field3"));
    }

    #[test]
    fn test_schema_cache_field_with_name() {
        let schema = Schema::new(vec![
            Field::new("field1", DataType::Int32, false),
            Field::new("field2", DataType::Utf8, false),
        ]);

        let cache = SchemaCache::new(schema);
        let field = cache.field_with_name("field1");
        assert!(field.is_some());
        assert_eq!(field.unwrap().name(), "field1");

        let field = cache.field_with_name("nonexistent");
        assert!(field.is_none());
    }

    #[test]
    fn test_schema_cache_size() {
        let schema = Schema::new(vec![
            Field::new("field1", DataType::Int32, false),
            Field::new("field2", DataType::Utf8, false),
        ]);

        let cache = SchemaCache::new(schema);
        let size = cache.size();
        assert!(size > 0);
    }

    #[test]
    fn test_schema_cache_hash_key() {
        let schema1 = Schema::new(vec![Field::new("field1", DataType::Int32, false)]);
        let schema2 = Schema::new(vec![Field::new("field2", DataType::Utf8, false)]);

        let cache1 = SchemaCache::new(schema1.clone());
        let cache2 = SchemaCache::new(schema2);
        let cache3 = SchemaCache::new(schema1.clone());

        // Different schemas should have different hash keys
        assert_ne!(cache1.hash_key(), cache2.hash_key());
        // Same schema should have same hash key
        assert_eq!(cache1.hash_key(), cache3.hash_key());
    }

    fn names(schema: &Schema) -> Vec<&str> {
        schema.fields().iter().map(|f| f.name().as_str()).collect()
    }

    #[test]
    fn overlay_adds_sorted_and_retypes_in_place() {
        let metadata = HashMap::from([("created_at".to_string(), "1".to_string())]);
        // not sorted, as a schema created from its first request can be
        let schema = Schema::new(vec![
            Field::new("m", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ])
        .with_metadata(metadata.clone());

        assert!(overlay_fields(&schema, &[]).is_none());
        assert!(overlay_fields(&schema, &[Field::new("b", DataType::Utf8, true)]).is_none());

        // a type change alone keeps the order
        let retyped = overlay_fields(&schema, &[Field::new("m", DataType::Float64, true)]).unwrap();
        assert_eq!(names(&retyped), ["m", "b"]);
        assert_eq!(retyped.field(0).data_type(), &DataType::Float64);
        assert_eq!(retyped.metadata(), &metadata);

        // a type is never narrowed: the versions of a field give the same
        // schema in whichever order they are applied
        assert!(overlay_fields(&retyped, &[Field::new("m", DataType::Int64, true)]).is_none());
        let versions = [
            Field::new("m", DataType::Utf8, true),
            Field::new("m", DataType::Float64, true),
            Field::new("m", DataType::Int64, true),
        ];
        let mut reversed = versions.clone();
        reversed.reverse();
        for versions in [versions, reversed] {
            let mut applied = schema.clone();
            for version in versions {
                applied = overlay_fields(&applied, &[version]).unwrap_or(applied);
            }
            assert_eq!(applied.field(0).data_type(), &DataType::Utf8);
        }

        let added = overlay_fields(
            &schema,
            &[
                Field::new("z", DataType::Boolean, true),
                Field::new("a", DataType::Boolean, true),
                Field::new("m", DataType::Utf8, true),
            ],
        )
        .unwrap();
        assert_eq!(names(&added), ["a", "b", "m", "z"]);
        assert_eq!(added.field(2).data_type(), &DataType::Utf8);
        assert_eq!(added.metadata(), &metadata);
    }

    /// A stream that exists in the cache of this node, with no row left in
    /// `schema_fields` by an earlier run.
    async fn cached_stream(name: &str, fields: Vec<Field>) -> String {
        let stream_key = format!("test_org/logs/{name}");
        fields::test_setup(&stream_key).await;
        let metadata = HashMap::from([("created_at".to_string(), "1".to_string())]);
        STREAM_SCHEMAS_LATEST.write().await.insert(
            stream_key.clone(),
            SchemaCache::new(Schema::new(fields).with_metadata(metadata)),
        );
        stream_key
    }

    async fn cached_type(stream_key: &str, field: &str) -> Option<DataType> {
        STREAM_SCHEMAS_LATEST
            .read()
            .await
            .get(stream_key)
            .and_then(|cache| cache.field_with_name(field).cloned())
            .map(|field| field.data_type().clone())
    }

    fn is_cast(field: &Field) -> bool {
        field.metadata().get("zo_cast").map(String::as_str) == Some("true")
    }

    #[tokio::test]
    async fn registered_merge_adds_widens_and_casts_like_the_meta_merge() {
        let name = "merge_semantics";
        let stream_key = cached_stream(
            name,
            vec![
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Utf8, true),
            ],
        )
        .await;
        let merge = |fields: Vec<Field>, pin: bool| async move {
            merge_registered_fields(
                "test_org",
                name,
                StreamType::Logs,
                &Schema::new(fields),
                pin,
            )
            .await
            .unwrap()
            .expect("the stream exists")
        };

        // a new field next to an unchanged one
        let (schema, delta) = merge(
            vec![
                Field::new("a", DataType::Int64, true),
                Field::new("c", DataType::Boolean, true),
            ],
            false,
        )
        .await;
        assert_eq!(names(&schema), ["a", "b", "c"]);
        assert!(delta.is_empty());
        assert_eq!(
            schema.metadata().get("created_at").map(String::as_str),
            Some("1")
        );
        assert_eq!(cached_type(&stream_key, "c").await, Some(DataType::Boolean));
        let rows = fields::list_stream(&stream_key).await.unwrap();
        assert_eq!(rows, vec![Field::new("c", DataType::Boolean, true)]);

        // a widening: the delta carries the new type, uncast
        let (schema, delta) = merge(vec![Field::new("a", DataType::Float64, true)], false).await;
        assert_eq!(delta, vec![Field::new("a", DataType::Float64, true)]);
        assert_eq!(
            schema.field_with_name("a").unwrap().data_type(),
            &DataType::Float64
        );
        assert_eq!(cached_type(&stream_key, "a").await, Some(DataType::Float64));

        // not a widening: the data is cast to the registered type
        let (schema, delta) = merge(vec![Field::new("a", DataType::Int64, true)], false).await;
        assert_eq!(delta.len(), 1);
        assert!(is_cast(&delta[0]));
        assert_eq!(delta[0].data_type(), &DataType::Float64);
        assert_eq!(
            schema.field_with_name("a").unwrap().data_type(),
            &DataType::Float64
        );

        // pinned types: Boolean would widen to Utf8, and does not
        let (_, delta) = merge(vec![Field::new("c", DataType::Utf8, true)], true).await;
        assert_eq!(delta.len(), 1);
        assert!(is_cast(&delta[0]));
        assert_eq!(delta[0].data_type(), &DataType::Boolean);
        assert_eq!(cached_type(&stream_key, "c").await, Some(DataType::Boolean));

        let mut rows = fields::list_stream(&stream_key).await.unwrap();
        rows.sort_by(|a, b| a.name().cmp(b.name()));
        assert_eq!(
            rows,
            vec![
                Field::new("a", DataType::Float64, true),
                Field::new("c", DataType::Boolean, true)
            ]
        );
    }

    #[tokio::test]
    async fn registered_merge_takes_the_type_another_node_registered_first() {
        let name = "merge_other_node";
        let stream_key = cached_stream(name, vec![Field::new("a", DataType::Int64, true)]).await;
        // rows this node has not heard of yet
        let other = |name: &str, data_type: DataType| fields::Candidate {
            insert: Field::new(name, data_type.clone(), true),
            wanted: Field::new(name, data_type, true),
        };
        fields::register(
            &stream_key,
            &[other("x", DataType::Utf8), other("y", DataType::Int64)],
            false,
        )
        .await
        .unwrap();

        let inferred = Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Float64, true),
        ]);
        let (schema, delta) =
            merge_registered_fields("test_org", name, StreamType::Logs, &inferred, false)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(names(&schema), ["a", "x", "y"]);
        // x keeps the first registered type and this node casts to it;
        // y widens to what this node inferred
        assert_eq!(
            schema.field_with_name("x").unwrap().data_type(),
            &DataType::Utf8
        );
        assert_eq!(
            schema.field_with_name("y").unwrap().data_type(),
            &DataType::Float64
        );
        assert_eq!(delta.len(), 2);
        let x = delta.iter().find(|f| f.name() == "x").unwrap();
        let y = delta.iter().find(|f| f.name() == "y").unwrap();
        assert!(is_cast(x) && x.data_type() == &DataType::Utf8);
        assert!(!is_cast(y) && y.data_type() == &DataType::Float64);
        assert_eq!(cached_type(&stream_key, "x").await, Some(DataType::Utf8));
    }

    /// The read, merge and delete paths of the `meta` value account for the
    /// rows of the stream.
    #[tokio::test]
    async fn meta_paths_keep_and_remove_registered_fields() {
        let (org, name) = ("test_org", "meta_paths");
        let stream_key = format!("{org}/logs/{name}");
        infra_db::create_table().await.unwrap();
        fields::test_setup(&stream_key).await;
        // leftovers of an earlier run
        let _ = delete(org, StreamType::Logs, name, None).await;
        STREAM_SCHEMAS_LATEST.write().await.remove(&stream_key);

        // no schema yet: the registry leaves the creation to meta
        let inferred = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
        assert!(
            merge_registered_fields(org, name, StreamType::Logs, &inferred, false)
                .await
                .unwrap()
                .is_none()
        );
        merge(org, name, StreamType::Logs, &inferred, Some(1))
            .await
            .unwrap()
            .expect("the stream is created in meta");

        let row = fields::Candidate {
            insert: Field::new("r", DataType::Utf8, true),
            wanted: Field::new("r", DataType::Utf8, true),
        };
        fields::register(&stream_key, std::slice::from_ref(&row), false)
            .await
            .unwrap();
        let schema = get_from_db(org, name, StreamType::Logs).await.unwrap();
        assert_eq!(names(&schema), ["a", "r"]);

        // a merge of the meta value returns the row too
        let inferred = Schema::new(vec![Field::new("b", DataType::Boolean, true)]);
        let (schema, _) = merge(org, name, StreamType::Logs, &inferred, Some(2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(names(&schema), ["a", "b", "r"]);

        // a node that still merges the meta value (the registry is off
        // there) sees data for fields other nodes registered as rows
        let other = |name: &str, data_type: DataType| fields::Candidate {
            insert: Field::new(name, data_type.clone(), true),
            wanted: Field::new(name, data_type, true),
        };
        fields::register(
            &stream_key,
            &[other("s", DataType::Int64), other("t", DataType::Utf8)],
            false,
        )
        .await
        .unwrap();
        let inferred = Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("t", DataType::Int64, true),
        ]);
        let (schema, delta) = merge(org, name, StreamType::Logs, &inferred, Some(3))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(names(&schema), ["a", "b", "r", "s", "t"]);
        let data_type =
            |schema: &Schema, name: &str| schema.field_with_name(name).unwrap().data_type().clone();
        // a: widened in meta, as before; s: the wider type it was given in
        // meta stands over the row, nothing to cast; t: the row has the
        // wider type and the data is cast to it
        assert_eq!(data_type(&schema, "a"), DataType::Float64);
        assert_eq!(data_type(&schema, "s"), DataType::Utf8);
        assert_eq!(data_type(&schema, "t"), DataType::Utf8);
        assert_eq!(delta.len(), 2);
        let a = delta.iter().find(|f| f.name() == "a").unwrap();
        let t = delta.iter().find(|f| f.name() == "t").unwrap();
        assert!(!is_cast(a) && a.data_type() == &DataType::Float64);
        assert!(is_cast(t) && t.data_type() == &DataType::Utf8);
        // every node loads the same schema
        let loaded = get_from_db(org, name, StreamType::Logs).await.unwrap();
        assert_eq!(loaded.fields(), schema.fields());

        delete_fields(
            org,
            name,
            StreamType::Logs,
            vec!["r".to_string(), "s".to_string(), "t".to_string()],
        )
        .await
        .unwrap();
        let schema = get_from_db(org, name, StreamType::Logs).await.unwrap();
        assert_eq!(names(&schema), ["a", "b"]);

        fields::register(&stream_key, &[row], false).await.unwrap();
        delete(org, StreamType::Logs, name, None).await.unwrap();
        assert!(fields::list_stream(&stream_key).await.unwrap().is_empty());
        let schema = get_from_db(org, name, StreamType::Logs).await.unwrap();
        assert!(schema.fields().is_empty());
    }

    /// The cost of one new field on a wide stream (50k fields),
    /// through its `meta` value and through `schema_fields`, each including
    /// the rebuild of this node's cache entry. Other nodes are not in it:
    /// they reload the whole value for the former and apply an event for the
    /// latter.
    ///
    /// ```text
    /// ZO_META_STORE=postgres ZO_META_POSTGRES_DSN=postgres://... \
    ///   cargo test --release -p infra --lib \
    ///   schema::tests::bench_new_field_on_a_wide_stream -- --ignored --nocapture
    /// ```
    #[tokio::test]
    #[ignore = "benchmark"]
    async fn bench_new_field_on_a_wide_stream() {
        const WIDTH: usize = 50_000;
        const ROUNDS: u32 = 20;
        let (org, name) = ("test_org", "bench_wide");
        let stream_key = format!("{org}/logs/{name}");
        infra_db::create_table().await.unwrap();
        fields::test_setup(&stream_key).await;
        let _ = delete(org, StreamType::Logs, name, None).await;
        STREAM_SCHEMAS_LATEST.write().await.remove(&stream_key);
        let wide = Schema::new(
            (0..WIDTH)
                .map(|i| {
                    Field::new(
                        format!("request.querystring.field_{i:06}"),
                        DataType::Utf8,
                        true,
                    )
                })
                .collect::<Vec<_>>(),
        );
        merge(org, name, StreamType::Logs, &wide, Some(1))
            .await
            .unwrap();
        get_cache(org, name, StreamType::Logs).await.unwrap();
        let one = |prefix: &str, i: u32| {
            Schema::new(vec![Field::new(
                format!("{prefix}_{i}"),
                DataType::Utf8,
                true,
            )])
        };

        let started = std::time::Instant::now();
        for i in 0..ROUNDS {
            let (schema, _) = merge(org, name, StreamType::Logs, &one("meta", i), Some(2))
                .await
                .unwrap()
                .unwrap();
            STREAM_SCHEMAS_LATEST
                .write()
                .await
                .insert(stream_key.clone(), SchemaCache::new(schema));
        }
        let through_meta = started.elapsed() / ROUNDS;

        let started = std::time::Instant::now();
        for i in 0..ROUNDS {
            merge_registered_fields(org, name, StreamType::Logs, &one("row", i), false)
                .await
                .unwrap()
                .unwrap();
        }
        let through_rows = started.elapsed() / ROUNDS;

        let cached = get_cache(org, name, StreamType::Logs).await.unwrap();
        assert_eq!(cached.schema().fields().len(), WIDTH + 2 * ROUNDS as usize);
        println!(
            "one new field on a stream of {WIDTH} fields, mean of {ROUNDS}: meta {through_meta:?}, schema_fields {through_rows:?}"
        );
        delete(org, StreamType::Logs, name, None).await.unwrap();
        STREAM_SCHEMAS_LATEST.write().await.remove(&stream_key);
    }

    #[test]
    fn fields_hash_key_is_the_hash_of_the_schema_without_metadata() {
        let fields = vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ];
        let metadata = HashMap::from([("settings".to_string(), "{}".to_string())]);
        let cache = SchemaCache::new(Schema::new(fields.clone()).with_metadata(metadata));
        // the value ingest computed per request before the cache kept it
        let expected = cache
            .schema()
            .as_ref()
            .clone()
            .with_metadata(HashMap::new())
            .hash_key();
        assert_eq!(cache.fields_hash_key(), expected);
        assert_eq!(cache.clone().fields_hash_key(), expected);
        assert_ne!(cache.fields_hash_key(), cache.hash_key());
    }

    #[test]
    fn test_get_merge_schema_changes_multiple_fields() {
        // Test with multiple fields and mixed changes
        let schema = Schema::new(vec![
            Field::new("field1", DataType::Int32, false),
            Field::new("field2", DataType::Utf8, false),
            Field::new("field3", DataType::Float32, false),
        ]);

        let inferred_schema = Schema::new(vec![
            Field::new("field1", DataType::Int64, false), // Widening
            Field::new("field2", DataType::Utf8, false),  // No change
            Field::new("field3", DataType::Float64, false), // Widening
            Field::new("field4", DataType::Boolean, false), // New field
        ]);

        let (is_changed, delta, merged) = get_merge_schema_changes(&schema, &inferred_schema);
        assert!(is_changed);
        assert_eq!(delta.len(), 2); // Two widening conversions
        assert_eq!(merged.len(), 4); // All four fields
    }

    #[test]
    fn test_schema_cache_new_from_arc() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ]));
        let cache = SchemaCache::new_from_arc(schema.clone());
        assert_eq!(cache.schema().fields().len(), 2);
        assert!(!cache.hash_key().is_empty());
    }

    #[test]
    fn test_schema_cache_is_empty() {
        let empty = SchemaCache::new(Schema::new(Vec::<Field>::new()));
        assert!(empty.is_empty());

        let non_empty =
            SchemaCache::new(Schema::new(vec![Field::new("f", DataType::Boolean, false)]));
        assert!(!non_empty.is_empty());
    }

    #[test]
    fn test_schema_cache_schema_accessor() {
        let schema = Schema::new(vec![Field::new("f1", DataType::Int32, false)]);
        let cache = SchemaCache::new(schema);
        assert_eq!(cache.schema().fields().len(), 1);
    }

    #[tokio::test]
    async fn test_get_versions_of_entry_holding_newest_version_alone() {
        // what a node that is not a compactor caches for a stream
        let cache_key = "newest_alone/logs/stream";
        let newest = Schema::new(vec![Field::new("f1", DataType::Int32, false)]);
        STREAM_SCHEMAS
            .write()
            .await
            .insert(cache_key.to_string(), vec![(2000, newest.clone())]);
        // without a time range, as the stream delete handler asks to learn
        // whether the stream exists, and with ranges around the version
        for time_range in [None, Some((1000, 3000)), Some((0, 1000)), Some((3000, 0))] {
            let versions = get_versions("newest_alone", "stream", StreamType::Logs, time_range)
                .await
                .unwrap();
            assert_eq!(versions, vec![newest.clone()], "{time_range:?}");
        }
        STREAM_SCHEMAS.write().await.remove(cache_key);
    }
}
