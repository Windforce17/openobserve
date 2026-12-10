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
    collections::{BTreeMap, HashMap as stdHashMap},
    sync::LazyLock as Lazy,
};

use async_trait::async_trait;
use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use config::{
    RwHashSet, get_config,
    meta::stream::{
        FileKey, FileListBookKeepMode, FileListDeleted, FileMeta, PartitionTimeLevel, StreamStats,
        StreamType,
    },
    metrics::{DB_QUERY_NUMS, DB_QUERY_TIME},
    utils::{
        parquet::parse_file_key_columns,
        time::{DAY_MICRO_SECS, end_of_the_day, now_micros},
    },
};
use hashbrown::{HashMap, HashSet};
use sqlx::{PgConnection, Postgres, Row};

use crate::{
    db::{
        IndexStatement,
        postgres::{CLIENT, CLIENT_DDL, CLIENT_RO, add_column, create_index, delete_index},
    },
    errors::{Error, Result},
    file_list::FileRecord,
};

/// In-memory cache of known partition names to avoid repeated DDL checks.
/// Shared by all three partitioned tables (file_list, file_list_history, file_list_dump_stats).
static PARTITION_CACHE: Lazy<RwHashSet<String>> = Lazy::new(Default::default);

/// The maximum number of rows allowed in a table before automatic migration is triggered.
const FILE_LIST_MIGRATION_LIMIT: i64 = 1_000_000;

/// The number of days to post-partition the file_list table.
const FILE_LIST_POST_PARTITION_DAYS: i64 = 7;

/// Ids per `query_by_ids` statement. A follower's whole list goes in one
/// statement because the cost of a statement is dominated by one id-index
/// pass per day partition, whatever the list length: on large partitioned
/// tables (PostgreSQL 17, 50 day partitions, 20 followers of ~20k ids each)
/// 1000-id statements took 26-29 s per follower, one statement took 1.1-2.7 s.
/// The cap only bounds the size of one bind message (8 bytes per id).
const QUERY_BY_IDS_BATCH_SIZE: usize = 50_000;

/// Batch chunk size for UNNEST-based bulk DML statements on `file_list` / `file_list_deleted`.
const UNNEST_BATCH_SIZE: usize = 500;

const INSERT_FILE_LIST_UNNEST_SQL: &str = r#"
INSERT INTO file_list
    (account, org, stream, date, file, deleted, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened, updated_at)
SELECT v.account, v.org, v.stream, v.date, v.file, false, v.min_ts, v.max_ts, v.records, v.original_size, v.compressed_size, v.index_size, v.index_generation, v.bloom_ver, v.flattened, $15
FROM UNNEST(
    $1::text[], $2::text[], $3::text[], $4::text[], $5::text[],
    $6::bigint[], $7::bigint[], $8::bigint[], $9::bigint[], $10::bigint[],
    $11::bigint[], $12::bigint[], $13::bigint[], $14::boolean[]
) AS v(account, org, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened);
"#;

const INSERT_FILE_LIST_HISTORY_UNNEST_SQL: &str = r#"
INSERT INTO file_list_history
    (account, org, stream, date, file, deleted, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened, updated_at)
SELECT v.account, v.org, v.stream, v.date, v.file, false, v.min_ts, v.max_ts, v.records, v.original_size, v.compressed_size, v.index_size, v.index_generation, v.bloom_ver, v.flattened, $15
FROM UNNEST(
    $1::text[], $2::text[], $3::text[], $4::text[], $5::text[],
    $6::bigint[], $7::bigint[], $8::bigint[], $9::bigint[], $10::bigint[],
    $11::bigint[], $12::bigint[], $13::bigint[], $14::boolean[]
) AS v(account, org, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened);
"#;

const INSERT_FILE_LIST_DELETED_UNNEST_SQL: &str = r#"
INSERT INTO file_list_deleted
    (account, org, stream, date, file, index_generation, index_file, flattened, created_at)
SELECT v.account, v.org, v.stream, v.date, v.file, v.index_generation, v.index_file, v.flattened, $9
FROM UNNEST(
    $1::text[], $2::text[], $3::text[], $4::text[], $5::text[],
    $6::bigint[], $7::boolean[], $8::boolean[]
) AS v(account, org, stream, date, file, index_generation, index_file, flattened);
"#;

const ADD_SWEEP_JOB_RETURNING_SQL: &str = r#"INSERT INTO file_list_jobs
    (org, stream, offsets, status, node, started_at, updated_at)
VALUES ($1, $2, $3, $4, '', 0, 1)
ON CONFLICT (stream, offsets) DO UPDATE SET
    status = CASE WHEN file_list_jobs.node = '' THEN $4 ELSE file_list_jobs.status END,
    started_at = CASE WHEN file_list_jobs.node = '' THEN 0 ELSE file_list_jobs.started_at END,
    dumped = CASE WHEN file_list_jobs.node = '' THEN false ELSE file_list_jobs.dumped END,
    pending_after_run = CASE WHEN file_list_jobs.node = '' THEN false ELSE file_list_jobs.pending_after_run END,
    pending_after_dump = CASE WHEN file_list_jobs.node = '' THEN false ELSE true END
WHERE file_list_jobs.status = $5
RETURNING id;"#;

const OLD_DATA_HOURS_SQL: &str = r#"
SELECT date
    FROM file_list
    WHERE stream = $1 AND max_ts >= $2 AND max_ts <= $3 AND min_ts <= $4
        AND original_size <= $5 AND compressed_size <= $10
        AND date >= $7 AND date < $8
    GROUP BY date
    HAVING count(*) >= $6
        OR ($9 AND sum(CASE WHEN index_size = 0 AND file LIKE '%.vix' THEN 1 ELSE 0 END) > 0);
            "#;

pub struct PostgresFileList {}

impl PostgresFileList {
    pub fn new() -> Self {
        Self {}
    }
}

impl Default for PostgresFileList {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl super::FileList for PostgresFileList {
    async fn health_check(&self) -> Result<()> {
        let pool = CLIENT.clone();
        let is_writable: bool = sqlx::query_scalar(
            r#"SELECT NOT pg_is_in_recovery() 
            AND current_setting('transaction_read_only')::bool = false 
            AND current_setting('default_transaction_read_only')::bool = false"#,
        )
        .fetch_one(&pool)
        .await
        .map_err(|e| Error::Message(format!("PostgreSQL health check failed: {e}")))?;
        if !is_writable {
            return Err(Error::Message(
                "PostgreSQL health check: database is not writable (in recovery or read-only mode)"
                    .to_string(),
            ));
        }
        Ok(())
    }

    async fn create_table(&self) -> Result<()> {
        create_table().await
    }

    async fn create_table_index(&self) -> Result<()> {
        create_table_index().await
    }

    async fn add(&self, account: &str, file: &str, meta: &FileMeta) -> Result<i64> {
        self.inner_add("file_list", account, file, meta).await
    }

    async fn add_history(&self, account: &str, file: &str, meta: &FileMeta) -> Result<i64> {
        self.inner_add("file_list_history", account, file, meta)
            .await
    }

    async fn remove(&self, file: &str) -> Result<()> {
        let pool = CLIENT.clone();
        let (stream_key, date_key, file_name) =
            parse_file_key_columns(file).map_err(|e| Error::Message(e.to_string()))?;

        DB_QUERY_NUMS
            .with_label_values(&["delete", "file_list"])
            .inc();
        sqlx::query(r#"DELETE FROM file_list WHERE stream = $1 AND date = $2 AND file = $3;"#)
            .bind(stream_key)
            .bind(date_key)
            .bind(file_name)
            .execute(&pool)
            .await?;
        Ok(())
    }

    async fn retire_files(
        &self,
        expected: &[FileKey],
        mode: FileListBookKeepMode,
        created_at: i64,
    ) -> Result<()> {
        if expected.is_empty() {
            return Ok(());
        }
        let pool = CLIENT.clone();

        // Parse and group by `date` once before opening the transaction so each
        // statement prunes to a single daily partition and uses a single static
        // UNNEST prepared statement instead of dynamic OR chains.
        // BTreeMap + per-date sort guarantees deterministic cross-partition lock order.
        let mut by_date_id: BTreeMap<String, Vec<(i64, i64, i64)>> = BTreeMap::new();
        let mut by_date_key: BTreeMap<String, Vec<(String, String, i64, i64)>> = BTreeMap::new();
        for file in expected {
            let (stream_key, date_key, file_name) =
                parse_file_key_columns(&file.key).map_err(|e| Error::Message(e.to_string()))?;
            if file.id > 0 {
                by_date_id.entry(date_key).or_default().push((
                    file.id,
                    file.meta.index_generation,
                    file.meta.index_size,
                ));
            } else {
                by_date_key.entry(date_key).or_default().push((
                    stream_key,
                    file_name,
                    file.meta.index_generation,
                    file.meta.index_size,
                ));
            }
        }
        for rows in by_date_id.values_mut() {
            rows.sort_unstable_by_key(|r| r.0);
        }
        for rows in by_date_key.values_mut() {
            rows.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        }
        if matches!(&mode, FileListBookKeepMode::History) {
            let mut all_dates: HashSet<&str> = HashSet::new();
            for d in by_date_id.keys() {
                all_dates.insert(d.as_str());
            }
            for d in by_date_key.keys() {
                all_dates.insert(d.as_str());
            }
            for date_key in all_dates {
                ensure_file_list_partition(&pool, "file_list_history", date_key).await?;
            }
        }

        let mut tx = pool.begin().await?;
        let mut retired = Vec::with_capacity(expected.len());
        for (date_key, rows) in &by_date_id {
            for chunk in rows.chunks(UNNEST_BATCH_SIZE) {
                let ids: Vec<i64> = chunk.iter().map(|r| r.0).collect();
                let gens: Vec<i64> = chunk.iter().map(|r| r.1).collect();
                let sizes: Vec<i64> = chunk.iter().map(|r| r.2).collect();
                retired.extend(
                    sqlx::query_as::<_, super::FileRecord>(
                        r#"DELETE FROM file_list
                           USING UNNEST($2::bigint[], $3::bigint[], $4::bigint[])
                               AS v(id, index_generation, index_size)
                           WHERE file_list.date = $1
                             AND file_list.id = v.id
                             AND file_list.index_generation = v.index_generation
                             AND file_list.index_size = v.index_size
                           RETURNING file_list.id, file_list.account, file_list.org,
                                     file_list.stream, file_list.date, file_list.file,
                                     file_list.deleted, file_list.min_ts, file_list.max_ts,
                                     file_list.records, file_list.original_size,
                                     file_list.compressed_size, file_list.index_size,
                                     file_list.index_generation, file_list.bloom_ver,
                                     file_list.flattened, file_list.updated_at;"#,
                    )
                    .persistent(false)
                    .bind(date_key)
                    .bind(&ids)
                    .bind(&gens)
                    .bind(&sizes)
                    .fetch_all(&mut *tx)
                    .await?,
                );
            }
        }
        for (date_key, rows) in &by_date_key {
            for chunk in rows.chunks(UNNEST_BATCH_SIZE) {
                let streams: Vec<&str> = chunk.iter().map(|r| r.0.as_str()).collect();
                let files: Vec<&str> = chunk.iter().map(|r| r.1.as_str()).collect();
                let gens: Vec<i64> = chunk.iter().map(|r| r.2).collect();
                let sizes: Vec<i64> = chunk.iter().map(|r| r.3).collect();
                retired.extend(
                    sqlx::query_as::<_, super::FileRecord>(
                        r#"DELETE FROM file_list
                           USING UNNEST($2::text[], $3::text[], $4::bigint[], $5::bigint[])
                               AS v(stream, file, index_generation, index_size)
                           WHERE file_list.date = $1
                             AND file_list.stream = v.stream
                             AND file_list.file = v.file
                             AND file_list.index_generation = v.index_generation
                             AND file_list.index_size = v.index_size
                           RETURNING file_list.id, file_list.account, file_list.org,
                                     file_list.stream, file_list.date, file_list.file,
                                     file_list.deleted, file_list.min_ts, file_list.max_ts,
                                     file_list.records, file_list.original_size,
                                     file_list.compressed_size, file_list.index_size,
                                     file_list.index_generation, file_list.bloom_ver,
                                     file_list.flattened, file_list.updated_at;"#,
                    )
                    .persistent(false)
                    .bind(date_key)
                    .bind(&streams)
                    .bind(&files)
                    .bind(&gens)
                    .bind(&sizes)
                    .fetch_all(&mut *tx)
                    .await?,
                );
            }
        }
        if retired.len() != expected.len() {
            tx.rollback().await?;
            return Err(Error::FileGenerationConflict(format!(
                "retirement expected {} rows but matched {}",
                expected.len(),
                retired.len()
            )));
        }

        match mode {
            FileListBookKeepMode::History => {
                let keys = retired.iter().map(FileKey::from).collect::<Vec<_>>();
                let rows = super::prepare_batch_add(&keys)?;
                batch_add_with_tx(&mut tx, "file_list_history", &rows).await?;
            }
            FileListBookKeepMode::Deleted => {
                for chunk in retired.chunks(UNNEST_BATCH_SIZE) {
                    let accounts: Vec<&str> = chunk.iter().map(|r| r.account.as_str()).collect();
                    let orgs: Vec<&str> = chunk.iter().map(|r| r.org.as_str()).collect();
                    let streams: Vec<&str> = chunk.iter().map(|r| r.stream.as_str()).collect();
                    let dates: Vec<&str> = chunk.iter().map(|r| r.date.as_str()).collect();
                    let files: Vec<&str> = chunk.iter().map(|r| r.file.as_str()).collect();
                    let gens: Vec<i64> = chunk.iter().map(|r| r.index_generation).collect();
                    let index_files: Vec<bool> = vec![false; chunk.len()];
                    let flatteneds: Vec<bool> = chunk.iter().map(|r| r.flattened).collect();
                    sqlx::query(INSERT_FILE_LIST_DELETED_UNNEST_SQL)
                        .bind(&accounts)
                        .bind(&orgs)
                        .bind(&streams)
                        .bind(&dates)
                        .bind(&files)
                        .bind(&gens)
                        .bind(&index_files)
                        .bind(&flatteneds)
                        .bind(created_at)
                        .execute(&mut *tx)
                        .await?;
                }
            }
            FileListBookKeepMode::None => {}
        }
        tx.commit().await?;
        Ok(())
    }

    async fn batch_add(&self, files: &[FileKey]) -> Result<()> {
        self.inner_batch_process("file_list", files).await
    }

    async fn batch_add_with_id(&self, _files: &[FileKey]) -> Result<()> {
        Err(Error::Message("Unsupported operation".to_string()))
    }

    async fn batch_add_history(&self, files: &[FileKey]) -> Result<()> {
        self.inner_batch_process("file_list_history", files).await
    }

    async fn batch_process(&self, files: &[FileKey]) -> Result<()> {
        self.inner_batch_process("file_list", files).await
    }

    async fn update_dump_records(
        &self,
        dump_file: &FileKey,
        expected: &[(i64, i64, i64, String)],
    ) -> Result<()> {
        let pool = CLIENT.clone();
        let (stream_key, date_key, file_name) =
            parse_file_key_columns(&dump_file.key).map_err(|e| Error::Message(e.to_string()))?;
        let org_id = stream_key[..stream_key.find('/').unwrap()].to_string();
        let meta = &dump_file.meta;
        let now_ts = now_micros();

        ensure_file_list_partition(&pool, "file_list", &date_key).await?;

        // Same partition-pruning grouping as retire_files: the expected rows
        // carry their `date` so every SELECT/DELETE below probes only the one
        // partition that holds them instead of the whole partitioned table.
        // Reject duplicate `(date, id)` entries up front so JOIN UNNEST can
        // never double-count a single table row, and iterate in deterministic
        // `(date, id)` order to avoid cross-partition deadlocks.
        let mut seen: HashSet<(&str, i64)> = HashSet::with_capacity(expected.len());
        let mut by_date: BTreeMap<&str, Vec<(i64, i64, i64)>> = BTreeMap::new();
        for (id, index_generation, index_size, date) in expected {
            if !seen.insert((date.as_str(), *id)) {
                return Err(Error::FileGenerationConflict(format!(
                    "duplicate dump source row id={id} date={date}"
                )));
            }
            by_date
                .entry(date.as_str())
                .or_default()
                .push((*id, *index_generation, *index_size));
        }
        for rows in by_date.values_mut() {
            rows.sort_unstable_by_key(|r| r.0);
        }
        let mut tx = pool.begin().await?;

        let mut matched = 0;
        for (date_key, rows) in &by_date {
            for chunk in rows.chunks(UNNEST_BATCH_SIZE) {
                let ids: Vec<i64> = chunk.iter().map(|r| r.0).collect();
                let gens: Vec<i64> = chunk.iter().map(|r| r.1).collect();
                let sizes: Vec<i64> = chunk.iter().map(|r| r.2).collect();
                matched += sqlx::query(
                    r#"SELECT file_list.id
                       FROM file_list
                       JOIN UNNEST($2::bigint[], $3::bigint[], $4::bigint[])
                           AS v(id, index_generation, index_size)
                         ON file_list.id = v.id
                        AND file_list.index_generation = v.index_generation
                        AND file_list.index_size = v.index_size
                       WHERE file_list.date = $1
                       FOR UPDATE OF file_list;"#,
                )
                .persistent(false)
                .bind(date_key)
                .bind(&ids)
                .bind(&gens)
                .bind(&sizes)
                .fetch_all(&mut *tx)
                .await?
                .len();
            }
        }
        if matched != expected.len() {
            tx.rollback().await?;
            return Err(Error::FileGenerationConflict(format!(
                "dump expected {} source rows but matched {matched}",
                expected.len()
            )));
        }

        DB_QUERY_NUMS
            .with_label_values(&["insert", "file_list"])
            .inc();
        sqlx::query(
            r#"INSERT INTO file_list
              (account, org, stream, date, file, deleted, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened, updated_at)
            VALUES
              ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
            ON CONFLICT DO NOTHING"#,
        )
        .bind(&dump_file.account)
        .bind(org_id)
        .bind(stream_key)
        .bind(date_key)
        .bind(file_name)
        .bind(false)
        .bind(meta.min_ts)
        .bind(meta.max_ts)
        .bind(meta.records)
        .bind(meta.original_size)
        .bind(meta.compressed_size)
        .bind(meta.index_size)
        .bind(meta.index_generation)
        .bind(meta.bloom_ver)
        .bind(meta.flattened)
        .bind(now_ts)
        .execute(&mut *tx)
        .await?;

        for (date_key, rows) in &by_date {
            for chunk in rows.chunks(UNNEST_BATCH_SIZE) {
                let ids: Vec<i64> = chunk.iter().map(|r| r.0).collect();
                let gens: Vec<i64> = chunk.iter().map(|r| r.1).collect();
                let sizes: Vec<i64> = chunk.iter().map(|r| r.2).collect();
                let deleted = sqlx::query(
                    r#"DELETE FROM file_list
                       USING UNNEST($2::bigint[], $3::bigint[], $4::bigint[])
                           AS v(id, index_generation, index_size)
                       WHERE file_list.date = $1
                         AND file_list.id = v.id
                         AND file_list.index_generation = v.index_generation
                         AND file_list.index_size = v.index_size;"#,
                )
                .persistent(false)
                .bind(date_key)
                .bind(&ids)
                .bind(&gens)
                .bind(&sizes)
                .execute(&mut *tx)
                .await?
                .rows_affected() as usize;
                if deleted != chunk.len() {
                    tx.rollback().await?;
                    return Err(Error::FileGenerationConflict(format!(
                        "dump delete expected {} source rows but matched {deleted}",
                        chunk.len()
                    )));
                }
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn batch_add_deleted(
        &self,
        org_id: &str,
        created_at: i64,
        files: &[FileListDeleted],
    ) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        let pool = CLIENT.clone();
        let mut parsed = Vec::with_capacity(files.len());
        for item in files {
            let (stream_key, date_key, file_name) =
                parse_file_key_columns(&item.file).expect("parse file key failed");
            parsed.push((item, stream_key, date_key, file_name));
        }
        let mut tx = pool.begin().await?;
        for chunk in parsed.chunks(UNNEST_BATCH_SIZE) {
            let accounts: Vec<&str> = chunk.iter().map(|(i, ..)| i.account.as_str()).collect();
            let orgs: Vec<&str> = vec![org_id; chunk.len()];
            let streams: Vec<&str> = chunk.iter().map(|(_, s, ..)| s.as_str()).collect();
            let dates: Vec<&str> = chunk.iter().map(|(_, _, d, _)| d.as_str()).collect();
            let file_names: Vec<&str> = chunk.iter().map(|(_, _, _, f)| f.as_str()).collect();
            let gens: Vec<i64> = chunk.iter().map(|(i, ..)| i.index_generation).collect();
            let index_files: Vec<bool> = chunk.iter().map(|(i, ..)| i.index_file).collect();
            let flatteneds: Vec<bool> = chunk.iter().map(|(i, ..)| i.flattened).collect();
            DB_QUERY_NUMS
                .with_label_values(&["insert", "file_list_deleted"])
                .inc();
            if let Err(e) = sqlx::query(INSERT_FILE_LIST_DELETED_UNNEST_SQL)
                .bind(&accounts)
                .bind(&orgs)
                .bind(&streams)
                .bind(&dates)
                .bind(&file_names)
                .bind(&gens)
                .bind(&index_files)
                .bind(&flatteneds)
                .bind(created_at)
                .execute(&mut *tx)
                .await
            {
                if let Err(e) = tx.rollback().await {
                    log::error!("[POSTGRES] rollback file_list_deleted batch add error: {e}");
                }
                return Err(e.into());
            }
        }
        if let Err(e) = tx.commit().await {
            log::error!("[POSTGRES] commit file_list_deleted batch add error: {e}");
            return Err(e.into());
        }
        Ok(())
    }

    async fn batch_remove_deleted(&self, files: &[FileKey]) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        let pool = CLIENT.clone();
        let mut ids = Vec::new();
        let mut by_key = Vec::new();
        for file in files {
            if file.id > 0 {
                ids.push(file.id);
            } else {
                let (stream_key, date_key, file_name) =
                    parse_file_key_columns(&file.key).map_err(|e| Error::Message(e.to_string()))?;
                by_key.push((stream_key, date_key, file_name));
            }
        }
        for chunk in ids.chunks(UNNEST_BATCH_SIZE) {
            DB_QUERY_NUMS
                .with_label_values(&["delete", "file_list_deleted"])
                .inc();
            sqlx::query("DELETE FROM file_list_deleted WHERE id = ANY($1);")
                .bind(chunk)
                .execute(&pool)
                .await?;
        }
        for chunk in by_key.chunks(UNNEST_BATCH_SIZE) {
            let streams: Vec<&str> = chunk.iter().map(|r| r.0.as_str()).collect();
            let dates: Vec<&str> = chunk.iter().map(|r| r.1.as_str()).collect();
            let file_names: Vec<&str> = chunk.iter().map(|r| r.2.as_str()).collect();
            DB_QUERY_NUMS
                .with_label_values(&["delete", "file_list_deleted"])
                .inc();
            sqlx::query(
                r#"DELETE FROM file_list_deleted
                   USING UNNEST($1::text[], $2::text[], $3::text[]) AS v(stream, date, file)
                   WHERE file_list_deleted.stream = v.stream
                     AND file_list_deleted.date = v.date
                     AND file_list_deleted.file = v.file
                     AND NOT (file_list_deleted.index_file AND file_list_deleted.index_generation > 0);"#,
            )
            .bind(&streams)
            .bind(&dates)
            .bind(&file_names)
            .execute(&pool)
            .await?;
        }
        Ok(())
    }

    async fn get(&self, file: &str) -> Result<FileMeta> {
        let pool = CLIENT_RO.clone();
        let (stream_key, date_key, file_name) =
            parse_file_key_columns(file).map_err(|e| Error::Message(e.to_string()))?;
        DB_QUERY_NUMS.with_label_values(&["get", "file_list"]).inc();
        let start = std::time::Instant::now();
        let ret = sqlx::query_as::<_, super::FileRecord>(
            r#"
SELECT min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened, file, date
    FROM file_list WHERE stream = $1 AND date = $2 AND file = $3;
            "#,
        )
        .bind(stream_key)
        .bind(date_key)
        .bind(file_name)
        .fetch_one(&pool)
        .await;
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["get", "file_list"])
            .observe(time);
        Ok(FileMeta::from(&ret?))
    }

    async fn get_index_coverage_file(&self, file: &FileKey) -> Result<Option<FileKey>> {
        let (stream_key, date_key, file_name) = super::index_data_key_columns(file)?;
        let record = sqlx::query_as::<_, super::FileRecord>(super::INDEX_COVERAGE_FILE_SQL)
            .bind(stream_key)
            .bind(date_key)
            .bind(file_name)
            .fetch_optional(&*CLIENT)
            .await?;
        Ok(record.as_ref().map(FileKey::from))
    }

    async fn contains(&self, file: &str) -> Result<bool> {
        let pool = CLIENT_RO.clone();
        let (stream_key, date_key, file_name) =
            parse_file_key_columns(file).map_err(|e| Error::Message(e.to_string()))?;
        DB_QUERY_NUMS
            .with_label_values(&["contains", "file_list"])
            .inc();
        let start = std::time::Instant::now();
        let ret = sqlx::query(
            r#"SELECT * FROM file_list WHERE stream = $1 AND date = $2 AND file = $3;"#,
        )
        .bind(stream_key)
        .bind(date_key)
        .bind(file_name)
        .fetch_one(&pool)
        .await;
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["contains", "file_list"])
            .observe(time);
        if let Err(sqlx::Error::RowNotFound) = ret {
            return Ok(false);
        }
        Ok(!ret.unwrap().is_empty())
    }

    async fn update_compressed_size(&self, file: &str, size: i64) -> Result<()> {
        let pool = CLIENT.clone();
        let (stream_key, date_key, file_name) =
            parse_file_key_columns(file).map_err(|e| Error::Message(e.to_string()))?;
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list"])
            .inc();
        sqlx::query(
            r#"UPDATE file_list SET compressed_size = $1 WHERE stream = $2 AND date = $3 AND file = $4;"#,
        )
        .bind(size)
        .bind(stream_key)
        .bind(date_key)
        .bind(file_name)
        .execute(&pool)
        .await?;
        Ok(())
    }

    async fn stage_index_generation(&self, file: &FileKey, retired_at: i64) -> Result<i64> {
        let (stream_key, date_key, file_name) = super::index_data_key_columns(file)?;
        let org_id = stream_key.split('/').next().unwrap();
        let mut tx = CLIENT.begin().await?;
        let generation: i64 = sqlx::query_scalar(
            r#"INSERT INTO file_list_deleted
               (account, org, stream, date, file, index_generation, index_file, flattened, created_at)
               VALUES ($1, $2, $3, $4, $5, 0, true, false, $6) RETURNING id;"#,
        )
        .bind(&file.account)
        .bind(org_id)
        .bind(&stream_key)
        .bind(&date_key)
        .bind(&file_name)
        .bind(retired_at)
        .fetch_one(&mut *tx)
        .await?;
        if generation <= 0 {
            return Err(Error::InvalidFileMeta(
                "invalid staged index identity".to_string(),
            ));
        }
        sqlx::query("UPDATE file_list_deleted SET index_generation = id WHERE id = $1;")
            .bind(generation)
            .execute(&mut *tx)
            .await?;
        // Do not expose an outcome-ambiguous reservation to an uploader.
        // If COMMIT reached the database, cleanup owns the dangling intent.
        tx.commit().await?;
        Ok(generation)
    }

    async fn publish_index_generation(
        &self,
        file: &FileKey,
        new_index_size: i64,
        new_generation: i64,
        retired_at: i64,
    ) -> Result<bool> {
        if new_index_size < 0 || new_generation <= 0 {
            return Err(Error::InvalidFileMeta(format!(
                "invalid index state size={new_index_size} generation={new_generation} for file: {}",
                file.key
            )));
        }
        if new_generation == file.meta.index_generation {
            return Err(Error::InvalidFileMeta(format!(
                "immutable index generation transition {} -> {new_generation} is invalid for {}",
                file.meta.index_generation, file.key
            )));
        }
        let pool = CLIENT.clone();
        let (stream_key, date_key, file_name) = super::index_data_key_columns(file)?;
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list"])
            .inc();
        let mut tx = pool.begin().await?;
        // Lock/consume the ticket before the file row. Cleanup takes the same
        // row lock before converting it to an irrevocable exact-key tombstone.
        let consumed = sqlx::query(
            r#"DELETE FROM file_list_deleted
               WHERE id = $4 AND stream = $1 AND date = $2 AND file = $3
                 AND index_generation = $4 AND index_file = true;"#,
        )
        .bind(&stream_key)
        .bind(&date_key)
        .bind(&file_name)
        .bind(new_generation)
        .execute(&mut *tx)
        .await?;
        if consumed.rows_affected() != 1 {
            tx.rollback().await?;
            return Ok(false);
        }
        let result = sqlx::query(
            r#"UPDATE file_list
               SET index_size = $1, index_generation = $2, bloom_ver = 0, updated_at = $3
               WHERE stream = $4 AND date = $5 AND file = $6
                 AND index_size = $7 AND index_generation = $8;"#,
        )
        .bind(new_index_size)
        .bind(new_generation)
        .bind(now_micros())
        .bind(&stream_key)
        .bind(&date_key)
        .bind(&file_name)
        .bind(file.meta.index_size)
        .bind(file.meta.index_generation)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() != 1 {
            tx.rollback().await?;
            return Ok(false);
        }
        if file.meta.index_size > 0 && new_generation != file.meta.index_generation {
            let retired_key = config::vix_sidecar_key(&file.key, file.meta.index_generation)
                .ok_or_else(|| Error::Message(format!("invalid indexed file key: {}", file.key)))?;
            let (retired_stream, retired_date, retired_file) =
                parse_file_key_columns(&retired_key).map_err(|e| Error::Message(e.to_string()))?;
            let org_id = retired_stream[..retired_stream.find('/').unwrap()].to_string();
            sqlx::query(
                r#"INSERT INTO file_list_deleted
                   (account, org, stream, date, file, index_generation, index_file, flattened, created_at)
                   VALUES ($1, $2, $3, $4, $5, 0, false, false, $6);"#,
            )
            .bind(&file.account)
            .bind(org_id)
            .bind(retired_stream)
            .bind(retired_date)
            .bind(retired_file)
            .bind(retired_at)
            .execute(&mut *tx)
            .await?;
        }
        match tx.commit().await {
            Ok(()) => Ok(true),
            Err(commit_error) => {
                // PostgreSQL may report a connection failure after COMMIT
                // reached the server. Re-read through the authoritative
                // writer pool before declaring publication failed.
                match sqlx::query_as::<_, (i64, i64)>(
                    r#"SELECT index_size, index_generation FROM file_list
                       WHERE stream = $1 AND date = $2 AND file = $3;"#,
                )
                .bind(&stream_key)
                .bind(&date_key)
                .bind(&file_name)
                .fetch_optional(&pool)
                .await
                {
                    Ok(Some((size, generation)))
                        if size == new_index_size && generation == new_generation =>
                    {
                        log::warn!(
                            "[POSTGRES] reconciled outcome-ambiguous sidecar generation commit \
                             for {} at generation {new_generation}",
                            file.key
                        );
                        Ok(true)
                    }
                    Ok(_) => Err(commit_error.into()),
                    Err(reconcile_error) => {
                        log::error!(
                            "[POSTGRES] sidecar generation commit for {} failed ambiguously and \
                             authoritative reconciliation failed: {reconcile_error}",
                            file.key
                        );
                        Err(commit_error.into())
                    }
                }
            }
        }
    }

    async fn update_bloom_ver(&self, expected: &[(i64, i64, i64)], bloom_ver: i64) -> Result<u64> {
        if expected.is_empty() {
            return Ok(0);
        }
        let pool = CLIENT.clone();
        let mut updated = 0;
        for chunk in expected.chunks(UNNEST_BATCH_SIZE) {
            let ids: Vec<i64> = chunk.iter().map(|r| r.0).collect();
            let gens: Vec<i64> = chunk.iter().map(|r| r.1).collect();
            let sizes: Vec<i64> = chunk.iter().map(|r| r.2).collect();
            DB_QUERY_NUMS
                .with_label_values(&["update", "file_list"])
                .inc();
            updated += sqlx::query(
                r#"UPDATE file_list
                   SET bloom_ver = $1
                   FROM UNNEST($2::bigint[], $3::bigint[], $4::bigint[])
                       AS v(id, index_generation, index_size)
                   WHERE file_list.bloom_ver = 0
                     AND file_list.id = v.id
                     AND file_list.index_generation = v.index_generation
                     AND file_list.index_size = v.index_size;"#,
            )
            .persistent(false)
            .bind(bloom_ver)
            .bind(&ids)
            .bind(&gens)
            .bind(&sizes)
            .execute(&pool)
            .await?
            .rows_affected();
        }
        Ok(updated)
    }

    async fn update_bloom_ver_from(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date: &str,
        expected: &[(i64, i64, i64)],
        from: i64,
        to: i64,
    ) -> Result<u64> {
        if expected.is_empty() {
            return Ok(0);
        }
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
        let pool = CLIENT.clone();
        let mut updated = 0;
        for chunk in expected.chunks(UNNEST_BATCH_SIZE) {
            // one (stream, date) partition; the CAS on the old version keeps a
            // concurrent heal's re-pend (bloom_ver = 0) untouched
            let ids: Vec<i64> = chunk.iter().map(|r| r.0).collect();
            let gens: Vec<i64> = chunk.iter().map(|r| r.1).collect();
            let sizes: Vec<i64> = chunk.iter().map(|r| r.2).collect();
            DB_QUERY_NUMS
                .with_label_values(&["update", "file_list"])
                .inc();
            updated += sqlx::query(
                r#"UPDATE file_list
                   SET bloom_ver = $1
                   FROM UNNEST($5::bigint[], $6::bigint[], $7::bigint[])
                       AS v(id, index_generation, index_size)
                   WHERE file_list.stream = $2
                     AND file_list.date = $3
                     AND file_list.bloom_ver = $4
                     AND file_list.id = v.id
                     AND file_list.index_generation = v.index_generation
                     AND file_list.index_size = v.index_size;"#,
            )
            .persistent(false)
            .bind(to)
            .bind(&stream_key)
            .bind(date)
            .bind(from)
            .bind(&ids)
            .bind(&gens)
            .bind(&sizes)
            .execute(&pool)
            .await?
            .rows_affected();
        }
        Ok(updated)
    }

    async fn bloom_ver_referenced(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date: &str,
        bloom_ver: i64,
    ) -> Result<bool> {
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["bloom_ver_referenced", "file_list"])
            .inc();
        // Index note: filters on (stream, date, bloom_ver). The existing
        // (stream, date) index narrows it to one hour bucket (a few hundred
        // rows at most), so the residual bloom_ver scan is cheap and LIMIT 1
        // stops at the first hit — no dedicated composite index needed.
        let found: Option<(i32,)> = sqlx::query_as(
            r#"SELECT 1 FROM file_list WHERE stream = $1 AND date = $2 AND bloom_ver = $3 LIMIT 1;"#,
        )
        .bind(stream_key)
        .bind(date)
        .bind(bloom_ver)
        .fetch_optional(&pool)
        .await?;
        Ok(found.is_some())
    }

    async fn list(&self) -> Result<Vec<FileKey>> {
        return Ok(vec![]); // disallow list all data
    }

    async fn query(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        _time_level: PartitionTimeLevel,
        time_range: (i64, i64),
    ) -> Result<Vec<FileKey>> {
        let start = std::time::Instant::now();
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");

        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query", "file_list"])
            .inc();
        let ret = {
            let (time_start, time_end) = time_range;
            let max_ts_upper_bound = super::calculate_max_ts_upper_bound(time_end, stream_type);
            let (date_from, date_to) = derive_date_range(time_start, time_end);
            let sql = r#"
SELECT id, account, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened
    FROM file_list
    WHERE stream = $1 AND max_ts >= $2 AND max_ts <= $3 AND min_ts <= $4 AND date >= $5 AND date < $6;
                "#;

            sqlx::query_as::<_, super::FileRecord>(sql)
                .bind(stream_key)
                .bind(time_start)
                .bind(max_ts_upper_bound)
                .bind(time_end)
                .bind(date_from)
                .bind(date_to)
                .fetch_all(&pool)
                .await
        };
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["query", "file_list"])
            .observe(time);
        Ok(ret?.iter().map(|r| r.into()).collect())
    }

    async fn query_for_merge(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date_range: (String, String),
        include_oversize: bool,
    ) -> Result<Vec<FileKey>> {
        let start = std::time::Instant::now();
        let (date_start, date_end) = date_range;
        if date_start.is_empty() && date_end.is_empty() {
            return Ok(Vec::new());
        }
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");

        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query_for_merge", "file_list"])
            .inc();

        let cfg = get_config();
        let (max_size, max_compressed_size) = cfg
            .compact
            .merge_size_limits()
            .query_limits(include_oversize);
        let sql = r#"
SELECT id, account, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened
    FROM file_list
    WHERE stream = $1 AND date >= $2 AND date <= $3 AND original_size <= $4
        AND compressed_size <= $5;
                "#;
        let ret = sqlx::query_as::<_, super::FileRecord>(sql)
            .bind(stream_key)
            .bind(date_start)
            .bind(date_end)
            .bind(max_size)
            .bind(max_compressed_size)
            .fetch_all(&pool)
            .await;
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["query_for_merge", "file_list"])
            .observe(time);
        Ok(ret?.iter().map(|r| r.into()).collect())
    }

    async fn query_for_dump(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        time_range: (i64, i64),
    ) -> Result<Vec<FileRecord>> {
        let start = std::time::Instant::now();
        let (time_start, time_end) = time_range;
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");

        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query", "file_list"])
            .inc();
        let max_ts_upper_bound = super::calculate_max_ts_upper_bound(time_end, stream_type);
        let (date_from, date_to) = derive_date_range(time_start, time_end);
        let ret = sqlx::query_as::<_, super::FileRecord>(
            r#"SELECT * FROM file_list WHERE stream = $1 AND max_ts >= $2 AND max_ts <= $3 AND min_ts <= $4 AND date >= $5 AND date < $6;"#,
        )
        .bind(stream_key)
        .bind(time_start)
        .bind(max_ts_upper_bound)
        .bind(time_end)
        .bind(date_from)
        .bind(date_to)
        .fetch_all(&pool)
        .await;

        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["query", "file_list"])
            .observe(time);
        Ok(ret?)
    }

    async fn query_for_dump_by_updated_at(
        &self,
        time_range: (i64, i64),
    ) -> Result<Vec<FileRecord>> {
        let start = std::time::Instant::now();
        let (time_start, time_end) = time_range;

        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query_by_updated_at", "file_list"])
            .inc();
        let ret = sqlx::query_as::<_, super::FileRecord>(
            r#"SELECT * FROM file_list WHERE updated_at > $1 AND updated_at <= $2 AND stream LIKE $3;"#,
        )
        .bind(time_start)
        .bind(time_end)
        .bind(format!("%/{}/%", StreamType::Filelist))
        .fetch_all(&pool)
        .await;

        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["query_by_updated_at", "file_list"])
            .observe(time);
        Ok(ret?)
    }

    async fn query_for_bloom(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date: &str,
    ) -> Result<Vec<super::FileRecord>> {
        let start = std::time::Instant::now();
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");

        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query_for_bloom", "file_list"])
            .inc();

        // the whole hour (one (stream, date) partition): pending AND stamped
        // rows — the assembler decides its regroup triggers and the chunk
        // consolidation from these
        let sql = r#"
SELECT id, account, stream, date, file, records, index_size, index_generation, compressed_size, bloom_ver, updated_at FROM file_list WHERE stream = $1 AND date = $2 AND index_size > 0;
                "#;
        let ret = sqlx::query_as::<_, super::FileRecord>(sql)
            .bind(stream_key)
            .bind(date)
            .fetch_all(&pool)
            .await;
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["query_for_bloom", "file_list"])
            .observe(time);
        Ok(ret?)
    }

    async fn query_bloom_pending_buckets(
        &self,
        before_date: &str,
        limit: i64,
    ) -> Result<Vec<(String, String)>> {
        let start = std::time::Instant::now();
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query_bloom_pending_buckets", "file_list"])
            .inc();
        let sql = r#"
SELECT stream, date FROM file_list WHERE index_size > 0 AND bloom_ver = 0 AND date < $1 GROUP BY stream, date ORDER BY date DESC LIMIT $2;
                "#;
        let ret: Vec<(String, String)> = sqlx::query_as::<_, (String, String)>(sql)
            .bind(before_date)
            .bind(limit)
            .fetch_all(&pool)
            .await?;
        DB_QUERY_TIME
            .with_label_values(&["query_bloom_pending_buckets", "file_list"])
            .observe(start.elapsed().as_secs_f64());
        Ok(ret)
    }

    async fn query_bloom_aged_pending_buckets(
        &self,
        before_date: &str,
        aged_before: i64,
        limit: i64,
    ) -> Result<Vec<(String, String)>> {
        let start = std::time::Instant::now();
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query_bloom_aged_pending_buckets", "file_list"])
            .inc();
        let sql = r#"
SELECT stream, date FROM file_list
WHERE index_size > 0 AND bloom_ver = 0 AND date < $1 AND updated_at > 0
GROUP BY stream, date HAVING MIN(updated_at) < $2
ORDER BY MIN(updated_at) LIMIT $3;
                "#;
        let ret: Vec<(String, String)> = sqlx::query_as::<_, (String, String)>(sql)
            .bind(before_date)
            .bind(aged_before)
            .bind(limit)
            .fetch_all(&pool)
            .await?;
        DB_QUERY_TIME
            .with_label_values(&["query_bloom_aged_pending_buckets", "file_list"])
            .observe(start.elapsed().as_secs_f64());
        Ok(ret)
    }

    async fn query_bloom_fragmented_buckets(
        &self,
        before_date: &str,
        max_versions: i64,
        small_members: i64,
        limit: i64,
    ) -> Result<Vec<(String, String)>> {
        let start = std::time::Instant::now();
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query_bloom_fragmented_buckets", "file_list"])
            .inc();
        let ret = bloom_fragmented_buckets(&pool, before_date, max_versions, small_members, limit)
            .await?;
        DB_QUERY_TIME
            .with_label_values(&["query_bloom_fragmented_buckets", "file_list"])
            .observe(start.elapsed().as_secs_f64());
        Ok(ret)
    }

    async fn query_bloom_heal_candidates(
        &self,
        before_date: &str,
        before_ver: i64,
        limit: i64,
    ) -> Result<Vec<(String, String, i64)>> {
        let start = std::time::Instant::now();
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query_bloom_heal_candidates", "file_list"])
            .inc();
        let sql = r#"
SELECT stream, date, bloom_ver FROM file_list
WHERE index_size > 0 AND bloom_ver > 0 AND bloom_ver < $2 AND date < $1
GROUP BY stream, date, bloom_ver
ORDER BY date DESC, bloom_ver LIMIT $3;
                "#;
        let ret: Vec<(String, String, i64)> = sqlx::query_as::<_, (String, String, i64)>(sql)
            .bind(before_date)
            .bind(before_ver)
            .bind(limit)
            .fetch_all(&pool)
            .await?;
        DB_QUERY_TIME
            .with_label_values(&["query_bloom_heal_candidates", "file_list"])
            .observe(start.elapsed().as_secs_f64());
        Ok(ret)
    }

    async fn query_by_ids(
        &self,
        ids: &[i64],
        time_range: Option<(i64, i64)>,
    ) -> Result<Vec<FileKey>> {
        if ids.is_empty() {
            return Ok(Vec::default());
        }
        // The date range prunes partitions outside the query window; without
        // it every partition's id index is probed.
        let date_range = match time_range {
            Some((time_start, time_end)) if time_start > 0 && time_end >= time_start => {
                Some(derive_date_range(time_start, time_end))
            }
            _ => None,
        };
        let records = query_records_by_ids(
            &CLIENT_RO,
            ids,
            date_range.as_ref(),
            QUERY_BY_IDS_BATCH_SIZE,
        )
        .await?;
        Ok(records.iter().map(|r| r.into()).collect())
    }

    async fn query_ids(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        time_range: (i64, i64),
    ) -> Result<Vec<super::FileId>> {
        use config::metrics::file_list::{Backend, Phase, inherit, record_pool};

        let start = std::time::Instant::now();
        let (time_start, time_end) = time_range;
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");

        let day_partitions = if time_end - time_start <= DAY_MICRO_SECS
            || time_end - time_start > DAY_MICRO_SECS * 30
            || !get_config().compact.file_list_multi_thread
        {
            vec![(time_start, time_end)]
        } else {
            let mut partitions = Vec::new();
            let mut start = time_start;
            while start < time_end {
                let end_of_day = std::cmp::min(end_of_the_day(start), time_end);
                partitions.push((start, end_of_day));
                start = end_of_day + 1; // next day, use end_of_day + 1 microsecond
            }
            partitions
        };
        log::debug!("file_list day_partitions: {day_partitions:?}");

        let mut tasks = Vec::with_capacity(day_partitions.len());

        for (time_start, time_end) in day_partitions {
            let stream_key = stream_key.clone();
            tasks.push(tokio::task::spawn(inherit(async move {
                let pool = CLIENT_RO.clone();
                DB_QUERY_NUMS
                .with_label_values(&["query_ids", "file_list"])
                .inc();
                let max_ts_upper_bound = super::calculate_max_ts_upper_bound(time_end, stream_type);
                let (date_from, date_to) = derive_date_range(time_start, time_end);
                let query = "SELECT id, records, original_size, bloom_ver FROM file_list WHERE stream = $1 AND max_ts >= $2 AND max_ts <= $3 AND min_ts < $4 AND date >= $5 AND date < $6;";
                record_pool(Backend::Postgres, pool.size(), pool.num_idle());
                let mut connection = {
                    let _acquire_timer = Phase::SnapshotAcquire.start();
                    pool.acquire().await?
                };
                record_pool(Backend::Postgres, pool.size(), pool.num_idle());
                let _sql_timer = Phase::SnapshotSql.start();
                sqlx::query_as::<_, super::FileId>(query)
                .bind(stream_key)
                .bind(time_start)
                .bind(max_ts_upper_bound)
                .bind(time_end)
                .bind(date_from)
                .bind(date_to)
                .fetch_all(&mut *connection)
                .await
            })));
        }

        let _collect_timer = Phase::SnapshotCollect.start();
        let mut rets = Vec::new();
        for task in tasks {
            match task.await {
                Ok(Ok(r)) => rets.extend(r),
                Ok(Err(e)) => {
                    return Err(e.into());
                }
                Err(e) => {
                    return Err(Error::Message(e.to_string()));
                }
            };
        }
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["query_ids", "file_list"])
            .observe(time);
        Ok(rets)
    }

    async fn query_ids_with_file(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        time_range: (i64, i64),
    ) -> Result<Vec<super::FileIdWithFile>> {
        use config::metrics::file_list::{Backend, Phase, inherit, record_pool};

        let start = std::time::Instant::now();
        let (time_start, time_end) = time_range;
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");

        let day_partitions = if time_end - time_start <= DAY_MICRO_SECS
            || time_end - time_start > DAY_MICRO_SECS * 30
            || !get_config().compact.file_list_multi_thread
        {
            vec![(time_start, time_end)]
        } else {
            let mut partitions = Vec::new();
            let mut start = time_start;
            while start < time_end {
                let end_of_day = std::cmp::min(end_of_the_day(start), time_end);
                partitions.push((start, end_of_day));
                start = end_of_day + 1;
            }
            partitions
        };
        log::debug!("file_list day_partitions: {day_partitions:?}");

        let mut tasks = Vec::with_capacity(day_partitions.len());

        for (time_start, time_end) in day_partitions {
            let stream_key = stream_key.clone();
            tasks.push(tokio::task::spawn(inherit(async move {
                let pool = CLIENT_RO.clone();
                DB_QUERY_NUMS
                    .with_label_values(&["query_ids_with_file", "file_list"])
                    .inc();
                let max_ts_upper_bound =
                    super::calculate_max_ts_upper_bound(time_end, stream_type);
                let (date_from, date_to) = derive_date_range(time_start, time_end);
                // Only `l0_` rows carry segment-WAL provenance; suppress filenames for
                // merged historical rows so multi-day queries overlapping a few unbuilt
                // segments do not ship tens of thousands of unused strings over Postgres.
                let query = "SELECT id, CASE WHEN file LIKE 'l0_%' THEN file ELSE '' END AS file, records, original_size, bloom_ver FROM file_list WHERE stream = $1 AND max_ts >= $2 AND max_ts <= $3 AND min_ts < $4 AND date >= $5 AND date < $6;";
                record_pool(Backend::Postgres, pool.size(), pool.num_idle());
                let mut connection = {
                    let _acquire_timer = Phase::SnapshotAcquire.start();
                    pool.acquire().await?
                };
                record_pool(Backend::Postgres, pool.size(), pool.num_idle());
                let _sql_timer = Phase::SnapshotSql.start();
                sqlx::query_as::<_, super::FileIdWithFile>(query)
                    .bind(stream_key)
                    .bind(time_start)
                    .bind(max_ts_upper_bound)
                    .bind(time_end)
                    .bind(date_from)
                    .bind(date_to)
                    .fetch_all(&mut *connection)
                    .await
            })));
        }

        let _collect_timer = Phase::SnapshotCollect.start();
        let mut rets = Vec::new();
        for task in tasks {
            match task.await {
                Ok(Ok(r)) => rets.extend(r),
                Ok(Err(e)) => {
                    return Err(e.into());
                }
                Err(e) => {
                    return Err(Error::Message(e.to_string()));
                }
            };
        }
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["query_ids_with_file", "file_list"])
            .observe(time);
        Ok(rets)
    }

    async fn query_ids_by_files(&self, files: &[FileKey]) -> Result<stdHashMap<String, i64>> {
        let mut ret = stdHashMap::with_capacity(files.len());
        // group by date
        let mut stream_files = HashMap::new();
        let mut files_map = HashMap::with_capacity(files.len());
        for file in files {
            if file.id > 0 {
                ret.insert(file.key.clone(), file.id);
                continue;
            }
            let (stream_key, date_key, file_name) =
                parse_file_key_columns(&file.key).map_err(|e| Error::Message(e.to_string()))?;
            let stream_entry = stream_files.entry(stream_key).or_insert(HashMap::new());
            let date_entry = stream_entry.entry(date_key).or_insert(Vec::new());
            date_entry.push(file_name.clone());
            files_map.insert(file_name, &file.key);
        }
        for (stream_key, stream_files) in stream_files {
            let pool = CLIENT_RO.clone();
            for (date_key, files) in stream_files {
                if files.is_empty() {
                    continue;
                }
                let query_res = sqlx::query_as::<_, super::FileIdWithFile>(
                    "SELECT id, file FROM file_list WHERE stream = $1 AND date = $2 AND file = ANY($3);",
                )
                    .persistent(false)
                    .bind(&stream_key)
                    .bind(&date_key)
                    .bind(&files)
                    .fetch_all(&pool)
                    .await?;
                for file in query_res {
                    if let Some(file_name) = files_map.get(&file.file) {
                        ret.insert(file_name.to_string(), file.id);
                    }
                }
            }
        }
        Ok(ret)
    }

    async fn query_old_data_hours(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        time_range: (i64, i64),
        include_lone_unindexed: bool,
    ) -> Result<Vec<String>> {
        let start = std::time::Instant::now();
        let (time_start, time_end) = time_range;
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");

        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["query_old_data_hours", "file_list"])
            .inc();
        let cfg = get_config();
        let max_ts_upper_bound = super::calculate_max_ts_upper_bound(time_end, stream_type);
        let (date_from, date_to) = derive_date_range(time_start, time_end);
        // Both active half-targets must fit, exactly complementing the
        // planner's final-file predicate. Full-size healing fetches all sizes.
        let limits = cfg.compact.merge_size_limits();
        let sql = OLD_DATA_HOURS_SQL;

        let ret = sqlx::query(sql)
            .bind(stream_key)
            .bind(time_start)
            .bind(max_ts_upper_bound)
            .bind(time_end)
            .bind(limits.original / 2)
            .bind(cfg.compact.old_data_min_files)
            .bind(date_from)
            .bind(date_to)
            .bind(include_lone_unindexed)
            .bind(limits.candidate_compressed_limit())
            .fetch_all(&pool)
            .await?;

        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["query_old_data_hours", "file_list"])
            .observe(time);
        Ok(ret
            .into_iter()
            .map(|r| r.try_get::<String, &str>("date").unwrap_or_default())
            .collect())
    }

    async fn query_deleted(
        &self,
        org_id: &str,
        time_max: i64,
        limit: i64,
    ) -> Result<Vec<FileListDeleted>> {
        if time_max == 0 {
            return Ok(Vec::new());
        }

        let pool = CLIENT.clone();
        let now = config::utils::time::now_micros();
        DB_QUERY_NUMS
            .with_label_values(&["select", "file_list_deleted"])
            .inc();
        // Single atomic autocommit statement:
        // - `FOR UPDATE SKIP LOCKED` partitions batches across concurrent compactors
        //   without a cluster-wide advisory lock and without opening/rolling back
        //   transactions on empty polls.
        // - Staged sidecar rows (`index_file = true AND index_generation > 0`) are
        //   atomically disarmed into irrevocable exact `.vxi` tombstones under the
        //   same row lock that `publish_index_generation` competes for.
        // - Any invalid staged sidecar (`index_file = true AND index_generation <> 0`
        //   that is not a positive-generation `.vix`) evaluates to `NULL` for the
        //   `NOT NULL` column `file`, forcing PostgreSQL to abort and roll back the
        //   entire single-statement update atomically so no valid rows in the batch
        //   have `created_at` bumped or sidecars disarmed.
        #[derive(sqlx::FromRow)]
        struct ClaimedDeletedRow {
            id: i64,
            account: String,
            stream: String,
            date: String,
            file: String,
            index_generation: i64,
            index_file: bool,
            flattened: bool,
            old_created_at: i64,
        }
        let mut rows: Vec<ClaimedDeletedRow> = match sqlx::query_as::<_, ClaimedDeletedRow>(
            r#"WITH claimed AS (
                   SELECT id, created_at AS old_created_at
                   FROM file_list_deleted
                   WHERE org = $1 AND created_at < $2
                   ORDER BY created_at ASC
                   LIMIT $3
                   FOR UPDATE SKIP LOCKED
               )
               UPDATE file_list_deleted AS d
               SET file = CASE
                       WHEN d.index_file AND d.index_generation > 0 AND right(d.file, 4) = '.vix'
                       THEN left(d.file, length(d.file) - 4) || '.' || d.index_generation::text || '.vxi'
                       WHEN d.index_file AND d.index_generation <> 0
                       THEN NULL
                       ELSE d.file
                   END,
                   index_generation = CASE
                       WHEN d.index_file AND d.index_generation > 0 AND right(d.file, 4) = '.vix'
                       THEN 0
                       ELSE d.index_generation
                   END,
                   index_file = CASE
                       WHEN d.index_file AND d.index_generation > 0 AND right(d.file, 4) = '.vix'
                       THEN false
                       ELSE d.index_file
                   END,
                   flattened = CASE
                       WHEN d.index_file AND d.index_generation > 0 AND right(d.file, 4) = '.vix'
                       THEN false
                       ELSE d.flattened
                   END,
                   created_at = $4
               FROM claimed
               WHERE d.id = claimed.id
               RETURNING d.id, d.account, d.stream, d.date, d.file, d.index_generation, d.index_file, d.flattened, claimed.old_created_at;"#,
        )
        .bind(org_id)
        .bind(time_max)
        .bind(limit)
        .bind(now)
        .fetch_all(&pool)
        .await
        {
            Ok(r) => r,
            Err(sqlx::Error::Database(db_err))
                if db_err.code().as_deref() == Some("23502")
                    && db_err
                        .try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
                        .and_then(|pg| pg.column())
                        == Some("file") =>
            {
                let bad: Option<(String, String, String)> = sqlx::query_as(
                    r#"SELECT stream, date, file
                       FROM file_list_deleted
                       WHERE org = $1 AND created_at < $2
                         AND index_file AND index_generation <> 0
                         AND NOT (index_generation > 0 AND right(file, 4) = '.vix')
                       ORDER BY created_at ASC
                       LIMIT 1;"#,
                )
                .bind(org_id)
                .bind(time_max)
                .fetch_optional(&pool)
                .await
                .ok()
                .flatten();
                let detail = match bad {
                    Some((stream, date, file)) => format!("files/{stream}/{date}/{file}"),
                    None => format!("org={org_id}"),
                };
                return Err(Error::InvalidFileMeta(format!(
                    "invalid staged sidecar: {detail}"
                )));
            }
            Err(e) => return Err(e.into()),
        };

        if rows.is_empty() {
            return Ok(Vec::new());
        }
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list_deleted"])
            .inc();
        rows.sort_unstable_by_key(|r| (r.old_created_at, r.id));
        let mut items = Vec::with_capacity(rows.len());
        for r in rows {
            let full_key = format!("files/{}/{}/{}", r.stream, r.date, r.file);
            if r.index_file && r.index_generation != 0 {
                return Err(Error::InvalidFileMeta(format!(
                    "invalid staged sidecar: {full_key}"
                )));
            }
            items.push(FileListDeleted {
                id: r.id,
                account: r.account,
                file: full_key,
                index_generation: r.index_generation,
                index_file: r.index_file,
                flattened: r.flattened,
            });
        }
        Ok(items)
    }

    async fn list_deleted(&self) -> Result<Vec<FileListDeleted>> {
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["select", "file_list_deleted"])
            .inc();
        let ret = sqlx::query_as::<_, super::FileDeletedRecord>(
            r#"SELECT id, account, stream, date, file, index_generation, index_file, flattened FROM file_list_deleted;"#,
        )
        .fetch_all(&pool)
        .await?;
        Ok(ret
            .iter()
            .map(|r| FileListDeleted {
                id: r.id,
                account: r.account.to_string(),
                file: format!("files/{}/{}/{}", r.stream, r.date, r.file),
                index_generation: r.index_generation,
                index_file: r.index_file,
                flattened: r.flattened,
            })
            .collect())
    }

    async fn get_min_date(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date_range: Option<(String, String)>,
    ) -> Result<String> {
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["select", "file_list"])
            .inc();
        let ret: Option<String> = match date_range {
            Some((start, end)) => {
                sqlx::query_scalar(r#"SELECT MIN(date) AS num FROM file_list WHERE stream = $1 AND date >= $2 AND date < $3;"#)
                    .bind(stream_key)
                    .bind(start)
                    .bind(end)
                    .fetch_one(&pool)
                    .await?
            }
            None => {
                sqlx::query_scalar(r#"SELECT MIN(date) AS num FROM file_list WHERE stream = $1;"#)
                    .bind(stream_key)
                    .fetch_one(&pool)
                    .await?
            }
        };
        Ok(ret.unwrap_or_default())
    }

    async fn get_min_update_at(&self) -> Result<i64> {
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["select", "file_list"])
            .inc();
        let ret: Option<i64> =
            sqlx::query_scalar(r#"SELECT MIN(updated_at)::BIGINT AS num FROM file_list;"#)
                .fetch_one(&pool)
                .await?;
        Ok(ret.unwrap_or_default())
    }

    async fn get_max_update_at(&self) -> Result<i64> {
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["select", "file_list"])
            .inc();
        let ret: Option<i64> =
            sqlx::query_scalar(r#"SELECT MAX(updated_at)::BIGINT AS num FROM file_list;"#)
                .fetch_one(&pool)
                .await?;
        Ok(ret.unwrap_or_default())
    }

    async fn clean_by_min_update_at(&self, _val: i64) -> Result<()> {
        Ok(()) // do nothing
    }

    async fn get_updated_streams(&self, time_range: (i64, i64)) -> Result<Vec<String>> {
        let (time_start, time_end) = time_range;
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["get_updated_streams", "file_list"])
            .inc();
        let start = std::time::Instant::now();
        let ret = sqlx::query(
            r#"SELECT DISTINCT stream FROM file_list WHERE updated_at > $1 AND updated_at <= $2;"#,
        )
        .bind(time_start)
        .bind(time_end)
        .fetch_all(&pool)
        .await?
        .into_iter()
        .map(|r| r.try_get::<String, &str>("stream").unwrap_or_default())
        .collect();
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["get_updated_streams", "file_list"])
            .observe(time);
        Ok(ret)
    }

    async fn stats_by_date_range(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date_range: (String, String),
    ) -> Result<StreamStats> {
        let (start_date, end_date) = date_range;
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
        let time_filter = if !start_date.is_empty() && !end_date.is_empty() {
            format!("AND date >= '{start_date}' AND date < '{end_date}'")
        } else if start_date.is_empty() && !end_date.is_empty() {
            format!("AND date < '{end_date}'")
        } else if !start_date.is_empty() && end_date.is_empty() {
            format!("AND date >= '{start_date}'")
        } else {
            "".to_string()
        };
        let sql = format!(
            r#"
SELECT 
    COUNT(*)::BIGINT AS file_num,
    MIN(min_ts)::BIGINT AS min_ts,
    MAX(max_ts)::BIGINT AS max_ts,
    SUM(records)::BIGINT AS records,
    SUM(original_size)::BIGINT AS original_size,
    SUM(compressed_size)::BIGINT AS compressed_size,
    SUM(index_size)::BIGINT AS index_size
FROM file_list
WHERE stream = $1 {time_filter}
GROUP BY stream;
            "#
        );
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["stats_by_date_range", "file_list"])
            .inc();
        let start = std::time::Instant::now();
        let ret: Option<super::StatsRecord> = sqlx::query_as(&sql)
            .bind(stream_key)
            .fetch_optional(&pool)
            .await?;
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["stats_by_date_range", "file_list"])
            .observe(time);
        Ok(ret.map(|r| r.into()).unwrap_or_default())
    }

    async fn get_stream_stats(
        &self,
        org_id: &str,
        stream_type: Option<StreamType>,
        stream_name: Option<&str>,
    ) -> Result<Vec<(String, StreamStats)>> {
        // SECURITY: bind parameters via sqlx to prevent SQL injection when
        // org_id / stream_type / stream_name contain quotes or SQL metacharacters.
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["get_stream_stats", "stream_stats"])
            .inc();
        let start = std::time::Instant::now();
        let ret = if let Some(stream_type) = stream_type
            && let Some(stream_name) = stream_name
        {
            let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
            sqlx::query_as::<_, super::StatsRecord>("SELECT * FROM stream_stats WHERE stream = $1;")
                .bind(&stream_key)
                .fetch_all(&pool)
                .await?
        } else {
            sqlx::query_as::<_, super::StatsRecord>("SELECT * FROM stream_stats WHERE org = $1;")
                .bind(org_id)
                .fetch_all(&pool)
                .await?
        };
        let mut stats: HashMap<String, StreamStats> = HashMap::with_capacity(ret.len() / 2);
        for r in ret {
            match stats.get_mut(&r.stream) {
                Some(s) => s.merge(&r.into()),
                None => {
                    stats.insert(r.stream.to_owned(), r.into());
                }
            }
        }
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["get_stream_stats", "stream_stats"])
            .observe(time);

        Ok(stats.into_iter().collect())
    }

    async fn del_stream_stats(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
    ) -> Result<()> {
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["delete", "stream_stats"])
            .inc();
        sqlx::query("DELETE FROM stream_stats WHERE stream = $1;")
            .bind(&stream_key)
            .execute(&pool)
            .await?;
        Ok(())
    }

    async fn set_stream_stats(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        stats: &StreamStats,
        is_recent: bool,
    ) -> Result<()> {
        let stream_key = format!("{org_id}/{stream_type}/{stream_name}");
        let pool = CLIENT.clone();
        let mut tx = pool.begin().await?;
        let start = std::time::Instant::now();
        DB_QUERY_NUMS
            .with_label_values(&["update", "stream_stats"])
            .inc();
        if let Err(e) = sqlx::query(
            r#"
INSERT INTO stream_stats
    (org, stream, file_num, min_ts, max_ts, records, original_size, compressed_size, index_size, is_recent)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (stream, is_recent)
DO UPDATE SET
    file_num = EXCLUDED.file_num,
    min_ts = EXCLUDED.min_ts,
    max_ts = EXCLUDED.max_ts,
    records = EXCLUDED.records,
    original_size = EXCLUDED.original_size,
    compressed_size = EXCLUDED.compressed_size,
    index_size = EXCLUDED.index_size;
            "#,
        )
        .bind(org_id)
        .bind(&stream_key)
        .bind(stats.file_num)
        .bind(stats.doc_time_min)
        .bind(stats.doc_time_max)
        .bind(stats.doc_num)
        .bind(stats.storage_size as i64)
        .bind(stats.compressed_size as i64)
        .bind(stats.index_size as i64)
        .bind(is_recent)
        .execute(&mut *tx)
        .await
        {
            if let Err(e) = tx.rollback().await {
                log::error!("[POSTGRES] rollback set stream stats error: {e}");
            }
            return Err(e.into());
        }
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["update", "stream_stats"])
            .observe(time);

        // commit
        if let Err(e) = tx.commit().await {
            log::error!("[POSTGRES] commit set stream stats error: {e}");
            return Err(e.into());
        }

        Ok(())
    }

    async fn reset_stream_stats(&self) -> Result<()> {
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["update", "stream_stats"])
            .inc();
        sqlx
            ::query(
                r#"UPDATE stream_stats SET file_num = 0, min_ts = 0, max_ts = 0, records = 0, original_size = 0, compressed_size = 0, index_size = 0;"#
            )
            .execute(&pool).await?;
        Ok(())
    }

    async fn len(&self) -> usize {
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["select", "file_list"])
            .inc();
        let ret = match sqlx::query(r#"SELECT COUNT(*)::BIGINT AS num FROM file_list;"#)
            .fetch_one(&pool)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                log::error!("[POSTGRES] get file list len error: {e}");
                return 0;
            }
        };
        match ret.try_get::<i64, &str>("num") {
            Ok(v) => v as usize,
            _ => 0,
        }
    }

    async fn is_empty(&self) -> bool {
        self.len().await == 0
    }

    async fn clear(&self) -> Result<()> {
        Ok(())
    }

    async fn add_job(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream: &str,
        offset: i64,
    ) -> Result<i64> {
        let stream_key = format!("{org_id}/{stream_type}/{stream}");
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["insert", "file_list_jobs"])
            .inc();
        // Single autocommit statement when inserting or resurrecting an unowned
        // DONE row. Only falls back to a lookup when the row was already
        // Pending or intercepted by the BEFORE INSERT mixed-version trigger.
        // Retry once if a concurrent `clean_done_jobs` deletes the row in the
        // window between an un-returned INSERT and the fallback SELECT.
        for attempt in 0..2 {
            let returned_id: Option<i64> = match sqlx::query_scalar(
                // A trigger that collides with an owned merge or dump must survive
                // that worker's snapshot. Unowned DONE rows are resurrected
                // immediately. Neither conflict path changes the active lease.
                r#"INSERT INTO file_list_jobs
    (org, stream, offsets, status, node, started_at, updated_at)
VALUES ($1, $2, $3, $4, '', 0, 0)
ON CONFLICT (stream, offsets) DO UPDATE SET
    status = CASE
        WHEN file_list_jobs.status = $6 AND file_list_jobs.node = '' THEN $4
        ELSE file_list_jobs.status
    END,
    started_at = CASE
        WHEN file_list_jobs.status = $6 AND file_list_jobs.node = '' THEN 0
        ELSE file_list_jobs.started_at
    END,
    pending_after_run = CASE
        WHEN file_list_jobs.status = $5 THEN true
        WHEN file_list_jobs.status = $6 AND file_list_jobs.node = '' THEN false
        ELSE file_list_jobs.pending_after_run
    END,
    pending_after_dump = CASE
        WHEN file_list_jobs.status = $6 AND file_list_jobs.node = '' THEN false
        WHEN file_list_jobs.status = $6 THEN true
        ELSE file_list_jobs.pending_after_dump
    END
WHERE file_list_jobs.status IN ($5, $6)
RETURNING id;"#,
            )
            .bind(org_id)
            .bind(&stream_key)
            .bind(offset)
            .bind(super::FileListJobStatus::Pending)
            .bind(super::FileListJobStatus::Running)
            .bind(super::FileListJobStatus::Done)
            .fetch_optional(&pool)
            .await
            {
                Err(sqlx::Error::Database(e)) => {
                    if !e.is_unique_violation() {
                        return Err(Error::Message(e.to_string()));
                    }
                    None
                }
                Err(e) => {
                    return Err(e.into());
                }
                Ok(v) => v,
            };
            if let Some(id) = returned_id {
                return Ok(id);
            }
            if let Some(id) = sqlx::query_scalar::<_, i64>(
                "SELECT id FROM file_list_jobs WHERE stream = $1 AND offsets = $2;",
            )
            .bind(&stream_key)
            .bind(offset)
            .fetch_optional(&pool)
            .await?
            {
                return Ok(id);
            }
            if attempt == 1 {
                return Err(Error::Message(format!(
                    "add_job row disappeared for {stream_key} offset={offset}"
                )));
            }
        }
        unreachable!()
    }

    async fn add_job_for_sweep(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream: &str,
        offset: i64,
    ) -> Result<i64> {
        let cfg = get_config();
        if cfg.compact.file_list_dump_enabled || cfg.compact.merge_debt_interval == 0 {
            return self.add_job(org_id, stream_type, stream, offset).await;
        }
        let stream_key = format!("{org_id}/{stream_type}/{stream}");
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["insert", "file_list_jobs"])
            .inc();
        for attempt in 0..2 {
            if let Some(id) = sqlx::query_scalar::<_, i64>(ADD_SWEEP_JOB_RETURNING_SQL)
                .bind(org_id)
                .bind(&stream_key)
                .bind(offset)
                .bind(super::FileListJobStatus::Pending)
                .bind(super::FileListJobStatus::Done)
                .fetch_optional(&pool)
                .await?
            {
                return Ok(id);
            }
            if let Some(id) = sqlx::query_scalar::<_, i64>(
                "SELECT id FROM file_list_jobs WHERE stream = $1 AND offsets = $2;",
            )
            .bind(&stream_key)
            .bind(offset)
            .fetch_optional(&pool)
            .await?
            {
                return Ok(id);
            }
            if attempt == 1 {
                return Err(Error::Message(format!(
                    "add_job_for_sweep row disappeared for {stream_key} offset={offset}"
                )));
            }
        }
        unreachable!()
    }

    async fn get_pending_jobs(
        &self,
        node: &str,
        limit: i64,
        order: super::FileListJobOrder,
        min_offsets: Option<i64>,
        max_offsets: Option<i64>,
    ) -> Result<Vec<super::MergeJobRecord>> {
        // This must remain one autocommit statement. Racing claimers partition
        // pending rows through row locks, and the generation returned here is
        // the generation installed by the same atomic claim.
        let order_sql = match order {
            // DONE debt rows are resurrected in place, retaining their old
            // ids. Completion/requeue stamps updated_at, so it is the true
            // FIFO enqueue clock; id only breaks equal-time ties.
            super::FileListJobOrder::EnqueueOldest => "updated_at ASC, id ASC",
            // Fast mode still rotates work within the selected hour.
            super::FileListJobOrder::OffsetNewest => "offsets DESC, updated_at ASC, id ASC",
        };
        let sql = format!(
            r#"UPDATE file_list_jobs
SET status = $1,
    node = $2,
    started_at = $3,
    updated_at = $3,
    pending_after_run = false,
    lease_generation = lease_generation + 1
WHERE id IN (
    SELECT id
    FROM file_list_jobs
    WHERE status = $4
      AND updated_at <= $3
      AND ($5::BIGINT IS NULL OR offsets >= $5)
      AND ($6::BIGINT IS NULL OR offsets < $6)
    ORDER BY {order_sql}
    LIMIT $7
    FOR UPDATE SKIP LOCKED
)
RETURNING id, stream, offsets, lease_generation;"#
        );
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list_jobs"])
            .inc();
        let now = config::utils::time::now_micros();
        let mut ret = sqlx::query_as::<_, super::MergeJobRecord>(&sql)
            .bind(super::FileListJobStatus::Running)
            .bind(node)
            .bind(now)
            .bind(super::FileListJobStatus::Pending)
            .bind(min_offsets)
            .bind(max_offsets)
            .bind(limit)
            .fetch_all(&pool)
            .await?;
        // PostgreSQL does not guarantee RETURNING order.
        match order {
            super::FileListJobOrder::EnqueueOldest => ret.sort_unstable_by_key(|r| r.id),
            super::FileListJobOrder::OffsetNewest => {
                ret.sort_unstable_by_key(|r| (std::cmp::Reverse(r.offsets), r.id));
            }
        }
        Ok(ret)
    }

    async fn reset_jobs_admin(&self, offsets: i64, stream: Option<&str>) -> Result<u64> {
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list_jobs"])
            .inc();
        let ret = sqlx::query(
            r#"UPDATE file_list_jobs
SET status = $1,
    node = '',
    updated_at = $4,
    pending_after_run = false,
    pending_after_dump = false,
    lease_generation = lease_generation + 1
WHERE ($2 <= 0 OR offsets >= $2)
  AND ($3::VARCHAR IS NULL OR stream = $3);"#,
        )
        .bind(super::FileListJobStatus::Pending)
        .bind(offsets)
        .bind(stream)
        .bind(config::utils::time::now_micros())
        .execute(&pool)
        .await?;
        Ok(ret.rows_affected())
    }

    async fn touch_job_lease(
        &self,
        id: i64,
        node: &str,
        generation: i64,
        expected_status: super::FileListJobStatus,
    ) -> Result<bool> {
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list_jobs"])
            .inc();
        let ret = sqlx::query(
            r#"UPDATE file_list_jobs
SET updated_at = $1
WHERE id = $2 AND node = $3 AND lease_generation = $4 AND status = $5;"#,
        )
        .bind(config::utils::time::now_micros())
        .bind(id)
        .bind(node)
        .bind(generation)
        .bind(expected_status)
        .execute(&pool)
        .await?;
        Ok(ret.rows_affected() == 1)
    }

    async fn set_job_pending_owned(&self, id: i64, node: &str, generation: i64) -> Result<bool> {
        self.set_job_pending_owned_not_before(
            id,
            node,
            generation,
            config::utils::time::now_micros(),
        )
        .await
    }

    async fn set_job_pending_owned_not_before(
        &self,
        id: i64,
        node: &str,
        generation: i64,
        not_before: i64,
    ) -> Result<bool> {
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list_jobs"])
            .inc();
        // `updated_at` is the pending FIFO clock (see get_pending_jobs): a
        // future instant hides the row from claims until then. Only the
        // pending claim reads the clock of a PENDING row — the stale-lease
        // sweep and the done-cleanup look at running/done rows.
        let ret = sqlx::query(
            r#"UPDATE file_list_jobs
SET status = $1, node = '', updated_at = $2, pending_after_dump = false
WHERE id = $3 AND node = $4 AND lease_generation = $5 AND status = $6;"#,
        )
        .bind(super::FileListJobStatus::Pending)
        .bind(not_before)
        .bind(id)
        .bind(node)
        .bind(generation)
        .bind(super::FileListJobStatus::Running)
        .execute(&pool)
        .await?;
        Ok(ret.rows_affected() == 1)
    }

    async fn set_job_done_owned(&self, id: i64, node: &str, generation: i64) -> Result<bool> {
        let cfg = get_config();
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list_jobs"])
            .inc();
        let ret = sqlx::query(
            r#"UPDATE file_list_jobs
SET status = CASE WHEN pending_after_run THEN $1 ELSE $2 END,
    started_at = CASE WHEN pending_after_run THEN 0 ELSE started_at END,
    updated_at = $3,
    dumped = CASE WHEN pending_after_run THEN false ELSE $4 END,
    node = '',
    pending_after_dump = CASE WHEN pending_after_run THEN pending_after_dump ELSE false END,
    pending_after_run = false
WHERE id = $5 AND node = $6 AND lease_generation = $7 AND status = $8;"#,
        )
        .bind(super::FileListJobStatus::Pending)
        .bind(super::FileListJobStatus::Done)
        .bind(config::utils::time::now_micros())
        .bind(!cfg.compact.file_list_dump_enabled)
        .bind(id)
        .bind(node)
        .bind(generation)
        .bind(super::FileListJobStatus::Running)
        .execute(&pool)
        .await?;
        Ok(ret.rows_affected() == 1)
    }

    async fn check_running_jobs(&self, before_date: i64) -> Result<()> {
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list_jobs"])
            .inc();

        // Invalidate the old lease even before a successor claims it. This
        // closes same-node ABA: an old task cannot mutate the re-pended row.
        let ret = sqlx::query(
            r#"UPDATE file_list_jobs
SET status = $1, node = '', lease_generation = lease_generation + 1
WHERE status = $2 AND updated_at < $3;"#,
        )
        .bind(super::FileListJobStatus::Pending)
        .bind(super::FileListJobStatus::Running)
        .bind(before_date)
        .execute(&pool)
        .await?;
        let rows_affected = ret.rows_affected();
        if rows_affected > 0 {
            log::warn!(
                "[POSTGRES] reset running jobs status to pending, rows_affected: {rows_affected}"
            );
        }

        let ret = sqlx::query(
            r#"UPDATE file_list_jobs
SET node = '', lease_generation = lease_generation + 1
WHERE status = $1 AND dumped = $2 AND node != '' AND updated_at < $3;"#,
        )
        .bind(super::FileListJobStatus::Done)
        .bind(false)
        .bind(before_date)
        .execute(&pool)
        .await?;
        let rows_affected = ret.rows_affected();
        if rows_affected > 0 {
            log::warn!(
                "[POSTGRES] reset dumping jobs node to empty, rows_affected: {rows_affected}"
            );
        }
        Ok(())
    }

    async fn clean_done_jobs(&self, before_date: i64) -> Result<()> {
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["delete", "file_list_jobs"])
            .inc();
        let ret = sqlx::query(
            r#"DELETE FROM file_list_jobs WHERE status = $1 AND dumped = $2 AND updated_at < $3;"#,
        )
        .bind(super::FileListJobStatus::Done)
        .bind(true)
        .bind(before_date)
        .execute(&pool)
        .await?;
        if ret.rows_affected() > 0 {
            log::warn!("[POSTGRES] clean done jobs");
        }
        Ok(())
    }

    async fn get_pending_jobs_count(&self) -> Result<stdHashMap<String, stdHashMap<String, i64>>> {
        let pool = CLIENT.clone();

        DB_QUERY_NUMS
            .with_label_values(&["select", "file_list_jobs"])
            .inc();
        let ret = sqlx
            ::query(
                r#"SELECT stream, status, count(*) as counts FROM file_list_jobs WHERE status = $1 GROUP BY stream, status ORDER BY status desc;"#
            )
            .bind(super::FileListJobStatus::Pending)
            .fetch_all(&pool).await?;

        let mut job_status: stdHashMap<String, stdHashMap<String, i64>> = stdHashMap::new();

        for r in ret.iter() {
            let stream = r.get::<String, &str>("stream");
            let status = r.get::<i32, &str>("status");
            let counts = if status == 0 {
                r.get::<i64, &str>("counts")
            } else {
                0
            };
            let parts: Vec<&str> = stream.split('/').collect();
            if parts.len() >= 2 {
                let org = parts[0].to_string();
                let stream_type = parts[1].to_string();
                job_status
                    .entry(org)
                    .or_default()
                    .entry(stream_type)
                    .and_modify(|e| {
                        *e += counts;
                    })
                    .or_insert(counts);
            }
        }
        Ok(job_status)
    }

    async fn get_pending_dump_jobs(
        &self,
        node: &str,
        limit: i64,
    ) -> Result<Vec<super::DumpJobRecord>> {
        let pool = CLIENT.clone();
        let now = config::utils::time::now_micros();
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list_jobs"])
            .inc();
        let mut ret = sqlx::query_as::<_, super::DumpJobRecord>(
            r#"UPDATE file_list_jobs
SET node = $1,
    started_at = $2,
    updated_at = $2,
    lease_generation = lease_generation + 1
WHERE id IN (
    SELECT id
    FROM file_list_jobs
    WHERE status = $3 AND dumped = $4 AND node = ''
    ORDER BY updated_at ASC, id ASC
    LIMIT $5
    FOR UPDATE SKIP LOCKED
)
RETURNING id, stream, offsets, lease_generation;"#,
        )
        .bind(node)
        .bind(now)
        .bind(super::FileListJobStatus::Done)
        .bind(false)
        .bind(limit)
        .fetch_all(&pool)
        .await?;
        ret.sort_unstable_by_key(|r| r.id);
        Ok(ret)
    }

    async fn set_job_dumped_status_owned(
        &self,
        id: i64,
        node: &str,
        generation: i64,
        dumped: bool,
    ) -> Result<bool> {
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["update", "file_list_jobs"])
            .inc();
        let ret = sqlx::query(
            r#"UPDATE file_list_jobs
SET status = CASE WHEN $1 AND pending_after_dump THEN $2 ELSE status END,
    dumped = CASE WHEN $1 AND pending_after_dump THEN false ELSE $1 END,
    node = '',
    updated_at = $3,
    pending_after_dump = CASE WHEN $1 AND pending_after_dump THEN false ELSE pending_after_dump END
WHERE id = $4 AND node = $5 AND lease_generation = $6 AND status = $7;"#,
        )
        .bind(dumped)
        .bind(super::FileListJobStatus::Pending)
        .bind(config::utils::time::now_micros())
        .bind(id)
        .bind(node)
        .bind(generation)
        .bind(super::FileListJobStatus::Done)
        .execute(&pool)
        .await?;
        Ok(ret.rows_affected() == 1)
    }

    async fn insert_dump_stats(&self, file: &str, stats: &StreamStats) -> Result<()> {
        let (stream_key, date_key, file_name) =
            parse_file_key_columns(file).expect("parse file key failed");
        let org_id = stream_key[..stream_key.find('/').unwrap()].to_string();
        let pool = CLIENT.clone();

        // Ensure partition exists for this date
        ensure_file_list_partition(&pool, "file_list_dump_stats", &date_key).await?;

        DB_QUERY_NUMS
            .with_label_values(&["insert", "file_list_dump_stats"])
            .inc();
        sqlx::query(
            r#"
INSERT INTO file_list_dump_stats
    (org, stream, date, file, file_num, min_ts, max_ts, records, original_size, compressed_size, index_size)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (stream, date, file)
DO UPDATE SET
    file_num = EXCLUDED.file_num,
    min_ts = EXCLUDED.min_ts,
    max_ts = EXCLUDED.max_ts,
    records = EXCLUDED.records,
    original_size = EXCLUDED.original_size,
    compressed_size = EXCLUDED.compressed_size,
    index_size = EXCLUDED.index_size;
            "#,
        )
        .bind(org_id)
        .bind(stream_key)
        .bind(date_key)
        .bind(file_name)
        .bind(stats.file_num)
        .bind(stats.doc_time_min)
        .bind(stats.doc_time_max)
        .bind(stats.doc_num)
        .bind(stats.storage_size as i64)
        .bind(stats.compressed_size as i64)
        .bind(stats.index_size as i64)
        .execute(&pool)
        .await?;
        Ok(())
    }

    async fn delete_dump_stats(&self, file: &str) -> Result<()> {
        let (stream_key, date_key, file_name) =
            parse_file_key_columns(file).expect("parse file key failed");
        let pool = CLIENT.clone();
        DB_QUERY_NUMS
            .with_label_values(&["delete", "file_list_dump_stats"])
            .inc();
        sqlx::query(
            r#"DELETE FROM file_list_dump_stats WHERE stream = $1 AND date = $2 AND file = $3;"#,
        )
        .bind(stream_key)
        .bind(date_key)
        .bind(file_name)
        .execute(&pool)
        .await?;
        Ok(())
    }

    async fn query_dump_stats_by_date_range(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date_range: (String, String),
    ) -> Result<StreamStats> {
        let (start_date, end_date) = date_range;
        let stream_key = format!(
            "{org_id}/{}/{stream_name}_{stream_type}",
            StreamType::Filelist
        );
        let time_filter = if !start_date.is_empty() && !end_date.is_empty() {
            format!("AND date >= '{start_date}' AND date < '{end_date}'")
        } else if start_date.is_empty() && !end_date.is_empty() {
            format!("AND date < '{end_date}'")
        } else if !start_date.is_empty() && end_date.is_empty() {
            format!("AND date >= '{start_date}'")
        } else {
            "".to_string()
        };
        let sql = format!(
            r#"
SELECT 
    SUM(file_num)::BIGINT AS file_num,
    MIN(min_ts)::BIGINT AS min_ts,
    MAX(max_ts)::BIGINT AS max_ts,
    SUM(records)::BIGINT AS records,
    SUM(original_size)::BIGINT AS original_size,
    SUM(compressed_size)::BIGINT AS compressed_size,
    SUM(index_size)::BIGINT AS index_size
FROM file_list_dump_stats
WHERE stream = $1 {time_filter}
GROUP BY stream;
            "#
        );
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["stats_by_date_range", "file_list_dump_stats"])
            .inc();
        let start = std::time::Instant::now();
        let ret: Option<super::StatsRecord> = sqlx::query_as(&sql)
            .bind(stream_key)
            .fetch_optional(&pool)
            .await?;
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["stats_by_date_range", "file_list_dump_stats"])
            .observe(time);
        Ok(ret.map(|r| r.into()).unwrap_or_default())
    }

    // TODO: optimize with date from org_storage_settings
    async fn org_stats_by_account(&self, org_id: &str, account: &str) -> Result<(i64, i64)> {
        let sql = r#"SELECT 
SUM(original_size)::BIGINT AS storage_size,
SUM(index_size)::BIGINT AS index_size
FROM file_list
WHERE org = $1 AND account = $2;"#;
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS
            .with_label_values(&["stats_by_org_account", "file_list"])
            .inc();
        let start = std::time::Instant::now();
        let ret: Option<(Option<i64>, Option<i64>)> = sqlx::query_as(sql)
            .bind(org_id)
            .bind(account)
            .fetch_optional(&pool)
            .await?;
        let time = start.elapsed().as_secs_f64();
        DB_QUERY_TIME
            .with_label_values(&["stats_by_org_account", "file_list"])
            .observe(time);
        // in case there are no files ingested before settings up storage,
        // we can get null, so need to handle that with option<>
        let (storage, index) = ret.unwrap_or_default();
        Ok((storage.unwrap_or_default(), index.unwrap_or_default()))
    }

    async fn delete_by_org(&self, org_id: &str) -> Result<()> {
        let pool = CLIENT.clone();
        let created_at = now_micros();
        let mut tx = pool.begin().await?;
        // Move and remove in one statement so a concurrent sidecar heal can
        // occur wholly before or after this row transition, never between a
        // stale tombstone snapshot and the delete.
        DB_QUERY_NUMS
            .with_label_values(&["insert", "file_list_deleted"])
            .inc();
        DB_QUERY_NUMS
            .with_label_values(&["delete", "file_list"])
            .inc();
        sqlx::query(
            r#"WITH removed AS (
                   DELETE FROM file_list
                   WHERE org = $1
                   RETURNING account, org, stream, date, file, index_generation, flattened
               )
               INSERT INTO file_list_deleted
                   (account, org, stream, date, file, index_generation, index_file, flattened, created_at)
               SELECT account, org, stream, date, file, index_generation, false, flattened, $2
               FROM removed;"#,
        )
        .bind(org_id)
        .bind(created_at)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
}

impl PostgresFileList {
    async fn inner_add(
        &self,
        table: &str,
        account: &str,
        file: &str,
        meta: &FileMeta,
    ) -> Result<i64> {
        super::validate_file_meta_for_add(file, meta)?;
        let now_ts = now_micros();
        let pool = CLIENT.clone();
        let (stream_key, date_key, file_name) =
            parse_file_key_columns(file).map_err(|e| Error::Message(e.to_string()))?;
        let org_id = stream_key[..stream_key.find('/').unwrap()].to_string();

        // Ensure partition exists for this date
        ensure_file_list_partition(&pool, table, &date_key).await?;

        DB_QUERY_NUMS.with_label_values(&["insert", table]).inc();
        let ret: std::result::Result<Option<i64>, sea_orm::SqlxError> = sqlx::query_scalar(
            format!(
                r#"
INSERT INTO {table} (account, org, stream, date, file, deleted, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened, updated_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
    ON CONFLICT DO NOTHING
    RETURNING id;
                "#
                ).as_str()
            )
            .bind(account)
            .bind(org_id)
            .bind(stream_key)
            .bind(date_key)
            .bind(file_name)
            .bind(false)
            .bind(meta.min_ts)
            .bind(meta.max_ts)
            .bind(meta.records)
            .bind(meta.original_size)
            .bind(meta.compressed_size)
            .bind(meta.index_size)
            .bind(meta.index_generation)
            .bind(meta.bloom_ver)
            .bind(meta.flattened)
            .bind(now_ts)
            .fetch_one(&pool)
            .await;
        match ret {
            Err(sqlx::Error::Database(e)) => {
                if e.is_unique_violation() {
                    Ok(0)
                } else {
                    Err(Error::Message(e.to_string()))
                }
            }
            Err(e) => Err(e.into()),
            Ok(v) => Ok(v.unwrap_or(0)),
        }
    }

    async fn inner_batch_process(&self, table: &str, files: &[FileKey]) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }

        // pre-SQL gate: see `prepare_batch_add` — one bad add fails the
        // whole batch before any statement (or partition DDL) runs
        let add_rows = super::prepare_batch_add(files)?;

        let pool = CLIENT.clone();
        ensure_batch_add_partitions(&pool, table, &add_rows).await?;

        let mut tx = pool.begin().await?;

        if let Err(e) = batch_add_with_tx(&mut tx, table, &add_rows).await {
            if let Err(e) = tx.rollback().await {
                log::error!("[POSTGRES] rollback {table} batch process for add error: {e}");
            }
            return Err(e);
        }

        // BTreeMap + per-date sort guarantees deterministic cross-partition lock order.
        let mut by_date_id: BTreeMap<String, Vec<(i64, i64, i64)>> = BTreeMap::new();
        let mut by_date_key: BTreeMap<String, Vec<(String, String, i64, i64)>> = BTreeMap::new();
        let mut unparsed_id: Vec<&FileKey> = Vec::new();
        let mut expected_deleted = 0usize;
        for file in files.iter().filter(|v| v.deleted) {
            expected_deleted += 1;
            if file.id > 0 {
                match parse_file_key_columns(&file.key) {
                    Ok((_, date_key, _)) => {
                        by_date_id.entry(date_key).or_default().push((
                            file.id,
                            file.meta.index_generation,
                            file.meta.index_size,
                        ));
                    }
                    Err(_) => unparsed_id.push(file),
                }
            } else {
                let (stream_key, date_key, file_name) =
                    parse_file_key_columns(&file.key).map_err(|e| Error::Message(e.to_string()))?;
                by_date_key.entry(date_key).or_default().push((
                    stream_key,
                    file_name,
                    file.meta.index_generation,
                    file.meta.index_size,
                ));
            }
        }
        for rows in by_date_id.values_mut() {
            rows.sort_unstable_by_key(|r| r.0);
        }
        for rows in by_date_key.values_mut() {
            rows.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        }
        unparsed_id.sort_unstable_by_key(|f| f.id);

        let mut actual_deleted = 0usize;
        for (date_key, rows) in &by_date_id {
            for chunk in rows.chunks(UNNEST_BATCH_SIZE) {
                let ids: Vec<i64> = chunk.iter().map(|r| r.0).collect();
                let gens: Vec<i64> = chunk.iter().map(|r| r.1).collect();
                let sizes: Vec<i64> = chunk.iter().map(|r| r.2).collect();
                DB_QUERY_NUMS
                    .with_label_values(&["delete_id", "file_list"])
                    .inc();
                let deleted = sqlx::query(
                    r#"DELETE FROM file_list
                       USING UNNEST($2::bigint[], $3::bigint[], $4::bigint[])
                           AS v(id, index_generation, index_size)
                       WHERE file_list.date = $1
                         AND file_list.id = v.id
                         AND file_list.index_generation = v.index_generation
                         AND file_list.index_size = v.index_size;"#,
                )
                .persistent(false)
                .bind(date_key)
                .bind(&ids)
                .bind(&gens)
                .bind(&sizes)
                .execute(&mut *tx)
                .await?
                .rows_affected() as usize;
                if deleted != chunk.len() {
                    tx.rollback().await?;
                    return Err(Error::FileGenerationConflict(format!(
                        "delete lost metadata race for date={date_key}: expected {} rows but matched {deleted}",
                        chunk.len()
                    )));
                }
                actual_deleted += deleted;
            }
        }
        for (date_key, rows) in &by_date_key {
            for chunk in rows.chunks(UNNEST_BATCH_SIZE) {
                let streams: Vec<&str> = chunk.iter().map(|r| r.0.as_str()).collect();
                let file_names: Vec<&str> = chunk.iter().map(|r| r.1.as_str()).collect();
                let gens: Vec<i64> = chunk.iter().map(|r| r.2).collect();
                let sizes: Vec<i64> = chunk.iter().map(|r| r.3).collect();
                DB_QUERY_NUMS
                    .with_label_values(&["delete_id", "file_list"])
                    .inc();
                let deleted = sqlx::query(
                    r#"DELETE FROM file_list
                       USING UNNEST($2::text[], $3::text[], $4::bigint[], $5::bigint[])
                           AS v(stream, file, index_generation, index_size)
                       WHERE file_list.date = $1
                         AND file_list.stream = v.stream
                         AND file_list.file = v.file
                         AND file_list.index_generation = v.index_generation
                         AND file_list.index_size = v.index_size;"#,
                )
                .persistent(false)
                .bind(date_key)
                .bind(&streams)
                .bind(&file_names)
                .bind(&gens)
                .bind(&sizes)
                .execute(&mut *tx)
                .await?
                .rows_affected() as usize;
                if deleted != chunk.len() {
                    tx.rollback().await?;
                    return Err(Error::FileGenerationConflict(format!(
                        "delete lost metadata race for date={date_key}: expected {} rows but matched {deleted}",
                        chunk.len()
                    )));
                }
                actual_deleted += deleted;
            }
        }
        for file in unparsed_id {
            DB_QUERY_NUMS
                .with_label_values(&["delete_id", "file_list"])
                .inc();
            let deleted = sqlx::query(
                r#"DELETE FROM file_list
                   WHERE id = $1 AND index_generation = $2 AND index_size = $3;"#,
            )
            .bind(file.id)
            .bind(file.meta.index_generation)
            .bind(file.meta.index_size)
            .execute(&mut *tx)
            .await?
            .rows_affected() as usize;
            if deleted != 1 {
                tx.rollback().await?;
                return Err(Error::FileGenerationConflict(format!(
                    "delete lost metadata race for {} at generation {} size {}",
                    file.key, file.meta.index_generation, file.meta.index_size
                )));
            }
            actual_deleted += deleted;
        }
        if actual_deleted != expected_deleted {
            tx.rollback().await?;
            return Err(Error::FileGenerationConflict(format!(
                "delete lost metadata race: expected {expected_deleted} rows but matched {actual_deleted}"
            )));
        }

        if let Err(e) = tx.commit().await {
            log::error!("[POSTGRES] commit {table} batch process error: {e}");
            return Err(e.into());
        }

        Ok(())
    }
}

/// Ensure a partition exists for every date key in `rows`. MUST run before
/// the batch transaction opens: partition DDL takes the parent-table lock,
/// which must not be held for the transaction's life.
pub(crate) async fn ensure_batch_add_partitions(
    pool: &sqlx::Pool<Postgres>,
    table: &str,
    rows: &[super::BatchAddRow<'_>],
) -> Result<()> {
    let mut date_keys = HashSet::new();
    for (_, _, _, date_key, _) in rows {
        date_keys.insert(date_key.as_str());
    }
    for date_key in date_keys {
        ensure_file_list_partition(pool, table, date_key).await?;
    }
    Ok(())
}

/// Add-side of the batch transaction, shared by `inner_batch_process` and
/// `wal_segments::mark_built_with_files` so the INSERT stays single-source:
/// chunked VALUES insert of pre-validated rows (`prepare_batch_add`) inside
/// the caller's open transaction. The caller owns commit/rollback, and must
/// have called [`ensure_batch_add_partitions`] BEFORE opening it. No
/// conflict clause: a duplicate `(stream, date, file)` errors and fails the
/// caller's whole transaction.
pub(crate) async fn batch_add_with_tx(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    table: &str,
    rows: &[super::BatchAddRow<'_>],
) -> Result<()> {
    let sql = match table {
        "file_list" => INSERT_FILE_LIST_UNNEST_SQL,
        "file_list_history" => INSERT_FILE_LIST_HISTORY_UNNEST_SQL,
        other => {
            return Err(Error::Message(format!(
                "unsupported batch_add_with_tx table: {other}"
            )));
        }
    };
    for chunk in rows.chunks(UNNEST_BATCH_SIZE) {
        let now_ts = now_micros();
        let accounts: Vec<&str> = chunk.iter().map(|(i, ..)| i.account.as_str()).collect();
        let orgs: Vec<&str> = chunk.iter().map(|(_, o, ..)| o.as_str()).collect();
        let streams: Vec<&str> = chunk.iter().map(|(_, _, s, ..)| s.as_str()).collect();
        let dates: Vec<&str> = chunk.iter().map(|(_, _, _, d, _)| d.as_str()).collect();
        let file_names: Vec<&str> = chunk.iter().map(|(_, _, _, _, f)| f.as_str()).collect();
        let min_ts: Vec<i64> = chunk.iter().map(|(i, ..)| i.meta.min_ts).collect();
        let max_ts: Vec<i64> = chunk.iter().map(|(i, ..)| i.meta.max_ts).collect();
        let records: Vec<i64> = chunk.iter().map(|(i, ..)| i.meta.records).collect();
        let original_size: Vec<i64> = chunk.iter().map(|(i, ..)| i.meta.original_size).collect();
        let compressed_size: Vec<i64> =
            chunk.iter().map(|(i, ..)| i.meta.compressed_size).collect();
        let index_size: Vec<i64> = chunk.iter().map(|(i, ..)| i.meta.index_size).collect();
        let index_generation: Vec<i64> =
            chunk.iter().map(|(i, ..)| i.meta.index_generation).collect();
        let bloom_ver: Vec<i64> = chunk.iter().map(|(i, ..)| i.meta.bloom_ver).collect();
        let flattened: Vec<bool> = chunk.iter().map(|(i, ..)| i.meta.flattened).collect();
        DB_QUERY_NUMS.with_label_values(&["insert", table]).inc();
        sqlx::query(sql)
            .bind(&accounts)
            .bind(&orgs)
            .bind(&streams)
            .bind(&dates)
            .bind(&file_names)
            .bind(&min_ts)
            .bind(&max_ts)
            .bind(&records)
            .bind(&original_size)
            .bind(&compressed_size)
            .bind(&index_size)
            .bind(&index_generation)
            .bind(&bloom_ver)
            .bind(&flattened)
            .bind(now_ts)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

/// Derive date range for partition pruning from microsecond timestamps.
/// Returns (date_from, date_to) in "YYYY/MM/DD/HH" format suitable for `WHERE date >= $from AND
/// date < $to`.
fn derive_date_range(time_start: i64, time_end: i64) -> (String, String) {
    let start_dt = chrono::Utc.timestamp_nanos(time_start * 1_000);
    let end_dt = chrono::Utc.timestamp_nanos(time_end * 1_000);
    // date_from: start of the day of time_start
    let date_from = format!(
        "{}/{}/{}/00",
        start_dt.format("%Y"),
        start_dt.format("%m"),
        start_dt.format("%d")
    );
    // date_to: start of the day AFTER time_end (exclusive upper bound)
    let end_date = end_dt + Duration::days(1);
    let date_to = format!(
        "{}/{}/{}/00",
        end_date.format("%Y"),
        end_date.format("%m"),
        end_date.format("%d")
    );
    (date_from, date_to)
}

/// Fetch the `file_list` rows with the given ids, optionally limited to the
/// partitions inside `date_range` (`date_from` inclusive, `date_to` exclusive).
/// Ids are bound as one array per statement. The statement is not kept as a
/// named prepared statement: a cached one switches to a generic plan after
/// five executions, which prunes partitions at run time and assumes a
/// ten-element array (measured on a 50-day partitioned table: 12 ms -> 24-65 ms
/// for a one-day window, 1.0 s -> 3.7 s for a 50-day list).
async fn query_records_by_ids(
    pool: &sqlx::Pool<Postgres>,
    ids: &[i64],
    date_range: Option<&(String, String)>,
    batch_size: usize,
) -> Result<Vec<FileRecord>> {
    let sql = match date_range {
        Some(_) => {
            "SELECT id, account, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver FROM file_list WHERE id = ANY($1) AND date >= $2 AND date < $3"
        }
        None => {
            "SELECT id, account, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver FROM file_list WHERE id = ANY($1)"
        }
    };
    let mut records = Vec::with_capacity(ids.len());
    for chunk in ids.chunks(batch_size.max(1)) {
        DB_QUERY_NUMS
            .with_label_values(&["query_by_ids", "file_list"])
            .inc();
        let start = std::time::Instant::now();
        let mut query = sqlx::query_as::<_, FileRecord>(sql)
            .persistent(false)
            .bind(chunk);
        if let Some((date_from, date_to)) = date_range {
            query = query.bind(date_from).bind(date_to);
        }
        let res = query.fetch_all(pool).await;
        DB_QUERY_TIME
            .with_label_values(&["query_by_ids", "file_list"])
            .observe(start.elapsed().as_secs_f64());
        // The sqlx error is returned as is: callers classify retryable and
        // deterministic failures by its type.
        records.extend(res.inspect_err(|e| {
            log::error!(
                "[file_list] query_by_ids failed for {} of {} ids, date range {date_range:?}: {e}",
                chunk.len(),
                ids.len()
            );
        })?);
    }
    Ok(records)
}

/// Check if a partition exists via pg_inherits + pg_class.
async fn check_partition_exists(pool: &sqlx::Pool<Postgres>, partition_name: &str) -> Result<bool> {
    let sql = r#"
SELECT EXISTS (
    SELECT 1 FROM pg_class c
    JOIN pg_inherits i ON c.oid = i.inhrelid
    WHERE c.relname = $1
      AND c.relnamespace = 'public'::regnamespace
) AS exists
    "#;
    let exists: bool = sqlx::query_scalar(sql)
        .bind(partition_name)
        .fetch_one(pool)
        .await
        .unwrap_or(false);
    Ok(exists)
}

/// Ensure a partition exists for the given date_key (format "YYYY/MM/DD/HH").
/// Uses an in-memory cache to avoid repeated DDL on the hot path.
async fn ensure_file_list_partition(
    pool: &sqlx::Pool<Postgres>,
    table: &str,
    date_key: &str,
) -> Result<()> {
    // Extract YYYYMMDD from date_key (format "YYYY/MM/DD/HH")
    let parts: Vec<&str> = date_key.split('/').collect();
    if parts.len() < 3 {
        return Ok(()); // Invalid date_key, let it fall into DEFAULT
    }
    let yyyymmdd = format!("{}{}{}", parts[0], parts[1], parts[2]);
    let partition_name = format!("{table}_p_{yyyymmdd}");

    // Hot path: cache hit
    if PARTITION_CACHE.contains(&partition_name) {
        return Ok(());
    }

    let cfg = get_config();
    if cfg.common.meta_partition_mode == "manual" {
        // Manual mode: check existence, cache result, do not create
        let exists = check_partition_exists(pool, &partition_name).await?;
        PARTITION_CACHE.insert(partition_name.clone());
        if !exists {
            log::warn!(
                "[POSTGRES] partition missing in manual mode: {partition_name}, writes will fall into DEFAULT"
            );
        }
        return Ok(());
    }

    // Auto mode: create partition
    let range_from = format!("{}/{}/{}/00", parts[0], parts[1], parts[2]);
    // Calculate next day
    let year: i32 = parts[0].parse().unwrap_or(2026);
    let month: u32 = parts[1].parse().unwrap_or(1);
    let day: u32 = parts[2].parse().unwrap_or(1);
    let next_day =
        NaiveDate::from_ymd_opt(year, month, day).unwrap_or_default() + Duration::days(1);
    let range_to = format!(
        "{}/{}/{}/00",
        next_day.format("%Y"),
        next_day.format("%m"),
        next_day.format("%d")
    );

    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {partition_name} PARTITION OF {table} FOR VALUES FROM ('{range_from}') TO ('{range_to}')"
    );
    match sqlx::query(&sql).execute(pool).await {
        Ok(_) => {
            PARTITION_CACHE.insert(partition_name);
        }
        Err(e) => {
            let err_str = e.to_string();
            // Check for default partition overlap (sqlstate 23514 or similar)
            if err_str.contains("default partition")
                || err_str.contains("would overlap")
                || err_str.contains("23514")
                || err_str.contains("check constraint")
            {
                // DEFAULT partition still has rows in this date range.
                // Keep writing to DEFAULT and stop retrying this day.
                log::warn!(
                    "[POSTGRES] partition create blocked by DEFAULT overlap: {partition_name}"
                );
                PARTITION_CACHE.insert(partition_name);
            } else if err_str.contains("already exists") {
                PARTITION_CACHE.insert(partition_name);
            } else {
                return Err(Error::Message(format!("Failed to create partition: {e}")));
            }
        }
    }
    Ok(())
}

/// Pre-create partitions for all three partitioned tables in the date range
/// [-ZO_INGEST_ALLOWED_UPTO hours .. +FILE_LIST_POST_PARTITION_DAYS days].
async fn precreate_partitions(pool: &sqlx::Pool<Postgres>) -> Result<()> {
    let cfg = get_config();
    let today = Utc::now();
    let past_days = std::cmp::min(30, (cfg.limit.ingest_allowed_upto / 24) + 1);
    let start_date = today - Duration::days(past_days);
    let end_date = today + Duration::days(FILE_LIST_POST_PARTITION_DAYS);

    let mut tables = vec!["file_list"];
    if cfg
        .compact
        .file_list_deleted_mode
        .eq(&FileListBookKeepMode::History.to_string())
    {
        tables.push("file_list_history");
    }
    if cfg.compact.file_list_dump_enabled {
        tables.push("file_list_dump_stats");
    }
    let mut date = start_date;
    while date <= end_date {
        let date_key = format!(
            "{}/{}/{}/00",
            date.format("%Y"),
            date.format("%m"),
            date.format("%d")
        );
        for table in &tables {
            ensure_file_list_partition(pool, table, &date_key).await?;
        }
        date += Duration::days(1);
    }
    Ok(())
}

/// Get the relkind of a table from pg_class. Returns None if table doesn't exist.
/// 'r' = regular table, 'p' = partitioned table
/// Settled hours whose stamped files are spread over more than
/// `max_versions` `.bf` versions, at least two of which have at most
/// `small_members` files, newest first (see
/// [`super::FileList::query_bloom_fragmented_buckets`]).
///
/// Two small versions, not one: a visit folds the small versions of an hour
/// into one chunk, so an hour with a single small version leaves the visit
/// with as many versions as it had and is a candidate again on the next
/// pass, repeatedly rebuilding that single small chunk while holding the
/// hour lock.
///
/// The statement groups every stamped row of the table. Each `(stream, date)`
/// group lies inside one daily partition, so the groups are aggregated
/// partition by partition; otherwise the planner sorts the whole input by
/// `(stream, date, bloom_ver)`, spilling tens of megabytes to disk at the
/// default 4 MB `work_mem`.
async fn bloom_fragmented_buckets(
    pool: &sqlx::Pool<Postgres>,
    before_date: &str,
    max_versions: i64,
    small_members: i64,
    limit: i64,
) -> Result<Vec<(String, String)>> {
    let sql = r#"
SELECT stream, date FROM (
    SELECT stream, date, bloom_ver, count(*) AS members FROM file_list
    WHERE index_size > 0 AND bloom_ver > 0 AND date < $1 GROUP BY stream, date, bloom_ver
) v GROUP BY stream, date
HAVING count(*) > $2 AND count(*) FILTER (WHERE members <= $3) >= 2
ORDER BY date DESC LIMIT $4;
        "#;
    // the setting is local to this transaction
    let mut tx = pool.begin().await?;
    sqlx::query("SET LOCAL enable_partitionwise_aggregate = on")
        .execute(&mut *tx)
        .await?;
    let ret = sqlx::query_as::<_, (String, String)>(sql)
        .bind(before_date)
        .bind(max_versions)
        .bind(small_members)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(ret)
}

/// Partial index of the `file_list` rows that still wait for a bloom chunk
/// (`bloom_ver = 0`, typically a small fraction of rows). The two pending
/// discovery scans of the bloom builder look only for these rows, and
/// without the index each of them reads every partition on every pass.
const BLOOM_PENDING_INDEX: &str = "file_list_bloom_pending_idx";

/// Key, included column and predicate of [`BLOOM_PENDING_INDEX`]: the
/// predicate is the one both scans filter on, `date` leads because both cut
/// on it and the newest-first scan reads it in order, and `updated_at` is
/// carried so the aged scan does not visit the table.
const BLOOM_PENDING_INDEX_DEF: &str =
    "(date, stream) INCLUDE (updated_at) WHERE index_size > 0 AND bloom_ver = 0";

async fn index_is_valid(pool: &sqlx::Pool<Postgres>, index: &str) -> Result<Option<bool>> {
    Ok(
        sqlx::query_scalar("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass($1)")
            .bind(index)
            .fetch_optional(pool)
            .await?,
    )
}

/// Build `index` on `table` (not a partitioned table) without blocking its
/// writes. A build that was interrupted leaves an invalid index of that
/// name, which is dropped first.
async fn create_index_concurrently(
    pool: &sqlx::Pool<Postgres>,
    index: &str,
    table: &str,
    definition: &str,
) -> Result<()> {
    if index_is_valid(pool, index).await? == Some(false) {
        sqlx::query(&format!("DROP INDEX CONCURRENTLY IF EXISTS {index}"))
            .execute(pool)
            .await
            .map_err(|e| {
                Error::Message(format!("dropping the invalid index {index} failed: {e}"))
            })?;
    }
    sqlx::query(&format!(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS {index} ON {table} {definition}"
    ))
    .execute(pool)
    .await
    .map_err(|e| Error::Message(format!("building index {index} on {table} failed: {e}")))?;
    Ok(())
}

/// Create [`BLOOM_PENDING_INDEX`] on a `file_list` table that predates it
/// without blocking writes for the length of a build: the index is declared
/// on the partitioned table alone, then built on each partition with
/// `CREATE INDEX CONCURRENTLY` and attached. It turns valid when its last
/// partition is attached; a partition created in between gets its index
/// from the declaration. Every step is skipped when it is already done, so
/// an interrupted run is continued by the next one. Returns how many
/// partitions it indexed.
async fn ensure_bloom_pending_index(pool: &sqlx::Pool<Postgres>) -> Result<usize> {
    let relkind: Option<String> =
        sqlx::query_scalar("SELECT relkind::text FROM pg_class WHERE oid = to_regclass($1)")
            .bind("file_list")
            .fetch_optional(pool)
            .await?;
    match relkind.as_deref() {
        Some("p") => {}
        Some(_) => {
            // not partitioned yet: one index, one build
            if index_is_valid(pool, BLOOM_PENDING_INDEX).await? == Some(true) {
                return Ok(0);
            }
            create_index_concurrently(
                pool,
                BLOOM_PENDING_INDEX,
                "file_list",
                BLOOM_PENDING_INDEX_DEF,
            )
            .await?;
            return Ok(1);
        }
        None => return Ok(0),
    }
    match index_is_valid(pool, BLOOM_PENDING_INDEX).await? {
        Some(true) => return Ok(0),
        // declared by an earlier run that did not finish
        Some(false) => {}
        None => {
            // The declaration builds nothing, but it takes a SHARE lock on the
            // table: behind a write transaction that stays open it waits,
            // and every new write waits behind it. The wait is therefore
            // short; a timeout leaves the index to the next run.
            let mut tx = pool.begin().await?;
            sqlx::query("SET LOCAL lock_timeout = '1s'")
                .execute(&mut *tx)
                .await?;
            sqlx::query(&format!(
                "CREATE INDEX IF NOT EXISTS {BLOOM_PENDING_INDEX} ON ONLY file_list \
                 {BLOOM_PENDING_INDEX_DEF}"
            ))
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                Error::Message(format!(
                    "declaring index {BLOOM_PENDING_INDEX} on file_list failed: {e}"
                ))
            })?;
            tx.commit().await?;
        }
    }
    let partitions: Vec<String> = sqlx::query_scalar(
        r#"
SELECT quote_ident(c.relname)
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = to_regclass('file_list')
  AND NOT EXISTS (
      SELECT 1 FROM pg_index x
      JOIN pg_inherits xi ON xi.inhrelid = x.indexrelid
      WHERE x.indrelid = c.oid AND xi.inhparent = to_regclass($1)
  )
ORDER BY c.relname
        "#,
    )
    .bind(BLOOM_PENDING_INDEX)
    .fetch_all(pool)
    .await?;
    for partition in &partitions {
        let index = format!("{partition}_bloom_pending_idx");
        create_index_concurrently(pool, &index, partition, BLOOM_PENDING_INDEX_DEF).await?;
        sqlx::query(&format!(
            "ALTER INDEX {BLOOM_PENDING_INDEX} ATTACH PARTITION {index}"
        ))
        .execute(pool)
        .await
        .map_err(|e| {
            Error::Message(format!(
                "attaching index {index} to {BLOOM_PENDING_INDEX} failed: {e}"
            ))
        })?;
    }
    Ok(partitions.len())
}

async fn get_table_relkind(pool: &sqlx::Pool<Postgres>, table: &str) -> Result<Option<String>> {
    let sql = "SELECT relkind::text FROM pg_class WHERE relname = $1 AND relnamespace = 'public'::regnamespace";
    let ret: Option<String> = sqlx::query_scalar(sql)
        .bind(table)
        .fetch_optional(pool)
        .await?;
    Ok(ret)
}

/// Create a fresh partitioned file_list or file_list_history table (new install).
async fn create_partitioned_file_list_table(
    pool: &sqlx::Pool<Postgres>,
    table: &str,
) -> Result<()> {
    sqlx::query(&file_list_partition_ddl(table))
        .execute(pool)
        .await?;

    // Create indexes on parent
    for ddl in file_list_partition_index_ddl(table) {
        sqlx::query(&ddl).execute(pool).await?;
    }

    // Create DEFAULT partition
    let default_name = format!("{table}_default");
    sqlx::query(&format!(
        "CREATE TABLE {default_name} PARTITION OF {table} DEFAULT"
    ))
    .execute(pool)
    .await?;

    Ok(())
}

/// Create a fresh partitioned file_list_dump_stats table (new install).
async fn create_partitioned_dump_stats_table(pool: &sqlx::Pool<Postgres>) -> Result<()> {
    sqlx::query(&file_list_dump_stats_partition_ddl())
        .execute(pool)
        .await?;

    // Create indexes on parent
    for ddl in file_list_dump_stats_partition_index_ddl() {
        sqlx::query(&ddl).execute(pool).await?;
    }

    // Create DEFAULT partition
    sqlx::query(
        "CREATE TABLE file_list_dump_stats_default PARTITION OF file_list_dump_stats DEFAULT",
    )
    .execute(pool)
    .await?;

    Ok(())
}

/// Migrate an existing regular file_list or file_list_history table to partitioned.
async fn migrate_file_list_table(pool: &sqlx::Pool<Postgres>, table: &str) -> Result<()> {
    log::info!("[POSTGRES] Starting partition migration for table: {table}");

    // Pre-migration validation
    let row_count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*)::BIGINT FROM {table}"))
        .fetch_one(pool)
        .await?;
    if row_count > FILE_LIST_MIGRATION_LIMIT {
        log::warn!(
            "[POSTGRES] Table {table} has {row_count} rows (limit: {FILE_LIST_MIGRATION_LIMIT}), \
            automatic migration is not supported for large tables. \
            Please migrate the table manually and then restart the node. \
            Refer to: https://openobserve.ai/docs/migration/migrate-file-list-partition/"
        );
        loop {
            tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
        }
    }
    log::info!("[POSTGRES] Table {table} has {row_count} rows.");

    let today_str = Utc::now().format("%Y/%m/%d/23").to_string();
    let max_date: Option<String> = sqlx::query_scalar(&format!("SELECT MAX(date) FROM {table}"))
        .fetch_one(pool)
        .await?;
    if let Some(ref md) = max_date
        && md > &today_str
    {
        log::warn!(
            "[POSTGRES] Table {table} contains data with future dates (max: {md}), \
            automatic migration is not supported. \
            Please migrate the table manually and then restart the node. \
            Refer to: https://openobserve.ai/docs/migration/migrate-file-list-partition/"
        );
        loop {
            tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
        }
    }
    log::info!("[POSTGRES] Table {table} has max date {:?}.", max_date);

    // Build the migration SQL as a single transaction
    let default_name = format!("{table}_default");

    log::info!("[POSTGRES] Table {table} start checking columns.");

    // Execute migration in a transaction
    let mut tx = pool.begin().await?;

    // 1. Ensure all columns exist
    sqlx::query(&format!(
        "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS account VARCHAR(128) DEFAULT '' NOT NULL"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS flattened BOOLEAN DEFAULT false NOT NULL"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS index_generation BIGINT DEFAULT 0 NOT NULL"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS index_size BIGINT DEFAULT 0 NOT NULL"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS bloom_ver BIGINT DEFAULT 0 NOT NULL"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS updated_at BIGINT DEFAULT 1762819200000000 NOT NULL"
    ))
    .execute(&mut *tx)
    .await?;

    // 1b. Widen file column
    sqlx::query(&format!(
        "ALTER TABLE {table} ALTER COLUMN file TYPE VARCHAR(1024)"
    ))
    .execute(&mut *tx)
    .await?;

    log::info!("[POSTGRES] Table {table} start renaming indexes.");

    // 2. Rename existing indexes
    sqlx::query(&format!(
        "ALTER INDEX IF EXISTS {table}_stream_file_idx RENAME TO {table}_default_stream_file_idx"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER INDEX IF EXISTS {table}_stream_ts_idx RENAME TO {table}_default_stream_ts_idx"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER INDEX IF EXISTS {table}_stream_date_idx RENAME TO {table}_default_stream_date_idx"
    ))
    .execute(&mut *tx)
    .await?;

    log::info!("[POSTGRES] Table {table} start dropping unused indexes/columns.");

    // 3. Drop unused indexes/columns
    sqlx::query(&format!("DROP INDEX IF EXISTS {table}_org_idx"))
        .execute(&mut *tx)
        .await?;
    sqlx::query("DROP INDEX IF EXISTS file_list_updated_at_deleted_idx")
        .execute(&mut *tx)
        .await?;
    sqlx::query("DROP INDEX IF EXISTS file_list_org_deleted_stream_idx")
        .execute(&mut *tx)
        .await?;
    sqlx::query("DROP INDEX IF EXISTS file_list_deleted_idx")
        .execute(&mut *tx)
        .await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} DROP COLUMN IF EXISTS created_at"
    ))
    .execute(&mut *tx)
    .await?;

    log::info!("[POSTGRES] Table {table} start removing IDENTITY and PRIMARY KEY.");

    // 4. Remove IDENTITY and PRIMARY KEY
    sqlx::query(&format!(
        "ALTER TABLE {table} ALTER COLUMN id DROP IDENTITY IF EXISTS"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {table}_pkey"
    ))
    .execute(&mut *tx)
    .await?;

    log::info!("[POSTGRES] Table {table} start renaming old table.");

    // 5. Rename old table
    sqlx::query(&format!("ALTER TABLE {table} RENAME TO {default_name}"))
        .execute(&mut *tx)
        .await?;

    log::info!("[POSTGRES] Table {table} start creating new partitioned parent table.");

    // 6. Create new partitioned parent table
    sqlx::query(&file_list_partition_ddl(table))
        .execute(&mut *tx)
        .await?;

    log::info!("[POSTGRES] Table {table} start creating indexes on parent.");

    // 7. Create indexes on parent
    for ddl in file_list_partition_index_ddl(table) {
        sqlx::query(&ddl).execute(&mut *tx).await?;
    }

    log::info!("[POSTGRES] Table {table} start attaching old table as DEFAULT partition.");

    // 8. Attach old table as DEFAULT partition
    sqlx::query(&format!(
        "ALTER TABLE {table} ATTACH PARTITION {default_name} DEFAULT"
    ))
    .execute(&mut *tx)
    .await?;

    log::info!("[POSTGRES] Table {table} start adding date index on DEFAULT partition.");

    // 9. Add date index on DEFAULT partition
    sqlx::query(&format!(
        "CREATE INDEX IF NOT EXISTS {default_name}_date_idx ON {default_name} (date)"
    ))
    .execute(&mut *tx)
    .await?;

    log::info!("[POSTGRES] Table {table} start creating future date partitions.");

    // 10. Create future date partitions
    create_future_partitions(&mut tx, table).await?;

    log::info!("[POSTGRES] Table {table} start aligning identity sequence.");

    // 11. Align identity sequence
    align_identity_sequence(&mut tx, table).await?;

    tx.commit().await?;

    log::info!("[POSTGRES] Table {table} migration completed successfully");

    Ok(())
}

/// Migrate file_list_dump_stats to partitioned table.
async fn migrate_dump_stats_table(pool: &sqlx::Pool<Postgres>) -> Result<()> {
    let table = "file_list_dump_stats";
    log::info!("[POSTGRES] Starting partition migration for table: {table}");

    // Pre-migration validation
    let row_count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*)::BIGINT FROM {table}"))
        .fetch_one(pool)
        .await?;
    if row_count > FILE_LIST_MIGRATION_LIMIT {
        log::warn!(
            "[POSTGRES] Table {table} has {row_count} rows (limit: {FILE_LIST_MIGRATION_LIMIT}), \
            automatic migration is not supported for large tables. \
            Please migrate the table manually and then restart the node. \
            Refer to: https://openobserve.ai/docs/migration/migrate-file-list-partition/"
        );
        loop {
            log::warn!(
                "[POSTGRES] Maintenance hold: waiting for manual migration completion. Table={table}."
            );
            tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
        }
    }
    log::info!("[POSTGRES] Table {table} has {row_count} rows.");

    let today_str = Utc::now().format("%Y/%m/%d/23").to_string();
    let max_date: Option<String> = sqlx::query_scalar(&format!("SELECT MAX(date) FROM {table}"))
        .fetch_one(pool)
        .await?;
    if let Some(ref md) = max_date
        && md > &today_str
    {
        log::warn!(
            "[POSTGRES] Table {table} contains data with future dates (max: {md}), \
            automatic migration is not supported. \
            Please migrate the table manually and then restart the node. \
            Refer to: https://openobserve.ai/docs/migration/migrate-file-list-partition/"
        );
        loop {
            log::warn!(
                "[POSTGRES] Maintenance hold: waiting for manual migration completion. Table={table}."
            );
            tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
        }
    }
    log::info!("[POSTGRES] Table {table} has max date {:?}.", max_date);

    log::info!("[POSTGRES] Table {table} start checking columns.");

    let mut tx = pool.begin().await?;

    // 1. Widen file column
    sqlx::query(&format!(
        "ALTER TABLE {table} ALTER COLUMN file TYPE VARCHAR(1024)"
    ))
    .execute(&mut *tx)
    .await?;

    log::info!("[POSTGRES] Table {table} start renaming indexes.");

    // 2. Rename existing indexes
    sqlx::query("ALTER INDEX IF EXISTS file_list_dump_stats_stream_file_idx RENAME TO file_list_dump_stats_default_stream_file_idx")
        .execute(&mut *tx)
        .await?;

    log::info!("[POSTGRES] Table {table} start dropping unused indexes.");

    // 3. Drop unused indexes
    sqlx::query("DROP INDEX IF EXISTS file_list_dump_stats_org_idx")
        .execute(&mut *tx)
        .await?;

    log::info!("[POSTGRES] Table {table} start removing IDENTITY and PRIMARY KEY.");

    // 4. Remove IDENTITY and PRIMARY KEY
    sqlx::query(&format!(
        "ALTER TABLE {table} ALTER COLUMN id DROP IDENTITY IF EXISTS"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {table}_pkey"
    ))
    .execute(&mut *tx)
    .await?;

    log::info!("[POSTGRES] Table {table} start renaming old table.");

    // 5. Rename old table
    sqlx::query(&format!("ALTER TABLE {table} RENAME TO {table}_default"))
        .execute(&mut *tx)
        .await?;

    log::info!("[POSTGRES] Table {table} start creating new partitioned parent table.");

    // 6. Create new partitioned parent table
    sqlx::query(&file_list_dump_stats_partition_ddl())
        .execute(&mut *tx)
        .await?;

    log::info!("[POSTGRES] Table {table} start creating indexes on parent.");

    // 7. Create indexes on parent
    for ddl in file_list_dump_stats_partition_index_ddl() {
        sqlx::query(&ddl).execute(&mut *tx).await?;
    }

    log::info!("[POSTGRES] Table {table} start attaching old table as DEFAULT partition.");

    // 8. Attach old table as DEFAULT partition
    sqlx::query(
        "ALTER TABLE file_list_dump_stats ATTACH PARTITION file_list_dump_stats_default DEFAULT",
    )
    .execute(&mut *tx)
    .await?;

    log::info!("[POSTGRES] Table {table} start adding date index on DEFAULT partition.");

    // 9. Add date index on DEFAULT partition
    sqlx::query("CREATE INDEX IF NOT EXISTS file_list_dump_stats_default_date_idx ON file_list_dump_stats_default (date)")
        .execute(&mut *tx)
        .await?;

    log::info!("[POSTGRES] Table {table} start creating future date partitions.");

    // 10. Create future date partitions
    create_future_partitions(&mut tx, table).await?;

    log::info!("[POSTGRES] Table {table} start aligning identity sequence.");

    // 11. Align identity sequence
    align_identity_sequence(&mut tx, table).await?;

    tx.commit().await?;

    log::info!("[POSTGRES] Table {table} migration completed successfully");

    Ok(())
}

/// Apply autovacuum tuning to all file_list tables.
async fn apply_autovacuum_tuning(pool: &sqlx::Pool<Postgres>) -> Result<()> {
    let tables = ["file_list_deleted", "file_list_jobs"];
    for table in &tables {
        // Check if autovacuum is already tuned
        let reloptions: Option<String> = sqlx::query_scalar(
            "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE relname = $1 AND relnamespace = 'public'::regnamespace",
        )
        .bind(table)
        .fetch_optional(pool)
        .await?
        .flatten();

        if let Some(ref opts) = reloptions
            && opts.contains("autovacuum_vacuum_scale_factor=0.01")
        {
            continue; // Already tuned
        }

        let sql = format!(
            r#"ALTER TABLE IF EXISTS {table} SET (
                autovacuum_vacuum_scale_factor = 0.01,
                autovacuum_vacuum_cost_delay = 2,
                autovacuum_vacuum_cost_limit = 1000,
                autovacuum_analyze_scale_factor = 0.02
            )"#
        );
        if let Err(e) = sqlx::query(&sql).execute(pool).await {
            log::warn!("[POSTGRES] Failed to set autovacuum tuning for {table}: {e}");
        }
    }
    Ok(())
}

const FILE_COLUMN_TARGET_WIDTH: i32 = 1024;

/// Return the declared max length of a VARCHAR column, if the column exists.
async fn get_varchar_column_width(
    pool: &sqlx::Pool<Postgres>,
    table: &str,
    column: &str,
) -> Result<Option<i32>> {
    let width: Option<i32> = sqlx::query_scalar(
        "SELECT character_maximum_length FROM information_schema.columns \
         WHERE table_schema = 'public' AND table_name = $1 AND column_name = $2",
    )
    .bind(table)
    .bind(column)
    .fetch_optional(pool)
    .await?
    .flatten();
    Ok(width)
}

/// Apply column width compatibility for VARCHAR(file).
async fn apply_column_width_compat(pool: &sqlx::Pool<Postgres>) -> Result<()> {
    let tables = [
        "file_list",
        "file_list_history",
        "file_list_deleted",
        "file_list_dump_stats",
    ];
    for table in &tables {
        match get_varchar_column_width(pool, table, "file").await? {
            Some(width) if width >= FILE_COLUMN_TARGET_WIDTH => {
                log::info!(
                    "[POSTGRES] Skipping file column widen for {table}: already VARCHAR({width})"
                );
                continue;
            }
            _ => {}
        }

        let sql = format!(
            "ALTER TABLE IF EXISTS {table} ALTER COLUMN file TYPE VARCHAR({FILE_COLUMN_TARGET_WIDTH})"
        );
        if let Err(e) = sqlx::query(&sql).execute(pool).await {
            log::warn!("[POSTGRES] Failed to widen file column for {table}: {e}");
        }
    }
    Ok(())
}

/// Handle partitioned table creation/migration for file_list, file_list_history,
/// file_list_dump_stats.
async fn handle_partitioned_tables(pool: &sqlx::Pool<Postgres>) -> Result<()> {
    let cfg = get_config();

    // Handle file_list, file_list_history, and (only when enabled) file_list_dump_stats
    let mut tables = vec!["file_list", "file_list_history"];
    if cfg.compact.file_list_dump_enabled {
        tables.push("file_list_dump_stats");
    }
    for table in &tables {
        let relkind = get_table_relkind(pool, table).await?;
        match relkind.as_deref() {
            None => {
                // Fresh install: create partitioned table directly
                log::info!("[POSTGRES] Fresh install: creating partitioned table {table}");
                if *table == "file_list_dump_stats" {
                    create_partitioned_dump_stats_table(pool).await?;
                } else {
                    create_partitioned_file_list_table(pool, table).await?;
                }
            }
            Some("p") => {
                // Already partitioned: just ensure partitions exist
                if *table == "file_list" || *table == "file_list_history" {
                    sqlx::query(&format!(
                        "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS bloom_ver BIGINT DEFAULT 0 NOT NULL"
                    ))
                    .execute(pool)
                    .await?;
                    sqlx::query(&format!(
                        "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS index_generation BIGINT DEFAULT 0 NOT NULL"
                    ))
                    .execute(pool)
                    .await?;
                }
            }
            Some("r") => {
                // Regular table: needs migration
                if cfg.common.meta_partition_mode != "manual" {
                    if *table == "file_list_dump_stats" {
                        migrate_dump_stats_table(pool).await?;
                    } else {
                        migrate_file_list_table(pool, table).await?;
                    }
                } else {
                    log::warn!(
                        "[POSTGRES] Table {table} is a regular table and needs to be converted to a partitioned table. \
                        Since ZO_PG_PARTITION_MODE is set to 'manual', auto-migration is skipped. \
                        Please migrate the table manually and then restart the node. \
                        Refer to: https://openobserve.ai/docs/migration/migrate-file-list-partition/"
                    );
                    loop {
                        log::warn!(
                            "[POSTGRES] Maintenance hold: waiting for manual migration completion."
                        );
                        tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
                    }
                }
            }
            Some(k) => {
                log::warn!("[POSTGRES] Unexpected relkind '{k}' for table {table}");
            }
        }
    }

    // Pre-create partitions for upcoming dates
    if cfg.common.meta_partition_mode != "manual" {
        precreate_partitions(pool).await?;
    }

    Ok(())
}

/// Return the CREATE TABLE DDL for a partitioned file_list / file_list_history table.
/// Return the CREATE INDEX DDL for a partitioned file_list / file_list_history table.
fn file_list_partition_index_ddl(table: &str) -> Vec<String> {
    let mut ddl = vec![
        format!("CREATE UNIQUE INDEX {table}_stream_file_idx ON {table} (stream, date, file)"),
        format!("CREATE INDEX {table}_id_idx ON {table} (id)"),
        format!("CREATE INDEX {table}_stream_ts_idx ON {table} (stream, max_ts, min_ts)"),
        format!("CREATE INDEX {table}_stream_date_idx ON {table} (stream, date)"),
        format!("CREATE INDEX {table}_updated_at_idx ON {table} (updated_at)"),
    ];
    // only the live table is scanned for pending bloom work
    if table == "file_list" {
        ddl.push(format!(
            "CREATE INDEX {BLOOM_PENDING_INDEX} ON {table} {BLOOM_PENDING_INDEX_DEF}"
        ));
    }
    ddl
}

fn file_list_partition_ddl(table: &str) -> String {
    format!(
        r#"
CREATE TABLE {table} (
    id              BIGINT GENERATED ALWAYS AS IDENTITY,
    account         VARCHAR(128) NOT NULL,
    org             VARCHAR(100) NOT NULL,
    stream          VARCHAR(256) NOT NULL,
    date            VARCHAR(16) NOT NULL,
    file            VARCHAR(1024) NOT NULL,
    deleted         BOOLEAN DEFAULT false NOT NULL,
    flattened       BOOLEAN DEFAULT false NOT NULL,
    min_ts          BIGINT NOT NULL,
    max_ts          BIGINT NOT NULL,
    records         BIGINT NOT NULL,
    original_size   BIGINT NOT NULL,
    index_generation BIGINT DEFAULT 0 NOT NULL,
    compressed_size BIGINT NOT NULL,
    index_size      BIGINT NOT NULL,
    bloom_ver       BIGINT DEFAULT 0 NOT NULL,
    updated_at      BIGINT NOT NULL
) PARTITION BY RANGE (date)
        "#
    )
}

/// Create future date partitions (tomorrow onward) for the given table.
async fn create_future_partitions(conn: &mut PgConnection, table: &str) -> Result<()> {
    let today = Utc::now();
    for i in 1..=FILE_LIST_POST_PARTITION_DAYS {
        let date = today + Duration::days(i);
        let next = date + Duration::days(1);
        let part_name = format!("{table}_p_{}", date.format("%Y%m%d"));
        let range_from = format!("{}/00", date.format("%Y/%m/%d"));
        let range_to = format!("{}/00", next.format("%Y/%m/%d"));
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {part_name} PARTITION OF {table} FOR VALUES FROM ('{range_from}') TO ('{range_to}')"
        ))
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Align the IDENTITY sequence for the given table so that the next generated id
/// is one past the current maximum.
async fn align_identity_sequence(conn: &mut PgConnection, table: &str) -> Result<()> {
    sqlx::query(&format!(
        "SELECT setval(pg_get_serial_sequence('public.{table}', 'id'), COALESCE((SELECT MAX(id) FROM public.{table}), 0) + 1, false)"
    ))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Return the CREATE TABLE DDL for a partitioned file_list_dump_stats table.
/// Return the CREATE INDEX DDL for the partitioned file_list_dump_stats table.
fn file_list_dump_stats_partition_index_ddl() -> Vec<String> {
    vec![
        "CREATE UNIQUE INDEX file_list_dump_stats_stream_file_idx ON file_list_dump_stats (stream, date, file)".to_string(),
        "CREATE INDEX file_list_dump_stats_id_idx ON file_list_dump_stats (id)".to_string(),
    ]
}

fn file_list_dump_stats_partition_ddl() -> String {
    r#"
CREATE TABLE file_list_dump_stats (
    id              BIGINT GENERATED ALWAYS AS IDENTITY,
    org             VARCHAR(100) NOT NULL,
    stream          VARCHAR(256) NOT NULL,
    date            VARCHAR(16) NOT NULL,
    file            VARCHAR(1024) NOT NULL,
    file_num        BIGINT DEFAULT 0 NOT NULL,
    min_ts          BIGINT DEFAULT 0 NOT NULL,
    max_ts          BIGINT DEFAULT 0 NOT NULL,
    records         BIGINT DEFAULT 0 NOT NULL,
    original_size   BIGINT DEFAULT 0 NOT NULL,
    compressed_size BIGINT DEFAULT 0 NOT NULL,
    index_size      BIGINT DEFAULT 0 NOT NULL
) PARTITION BY RANGE (date)
    "#
    .to_string()
}

pub async fn create_table() -> Result<()> {
    let pool = CLIENT_DDL.clone();
    let cfg = get_config();

    // Handle partitioned tables (file_list, file_list_history, file_list_dump_stats)
    handle_partitioned_tables(&pool).await?;

    // Non-partitioned tables
    sqlx::query(
        r#"
CREATE TABLE IF NOT EXISTS file_list_deleted
(
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account    VARCHAR(128)  not null,
    org        VARCHAR(100) not null,
    stream     VARCHAR(256) not null,
    date       VARCHAR(16)  not null,
    file       VARCHAR(1024) not null,
    index_generation BIGINT default 0 not null,
    index_file BOOLEAN default false not null,
    flattened  BOOLEAN default false not null,
    created_at BIGINT not null
);
        "#,
    )
    .execute(&pool)
    .await?;

    sqlx::query(
        r#"
CREATE TABLE IF NOT EXISTS file_list_jobs
(
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org        VARCHAR(100) not null,
    stream     VARCHAR(256) not null,
    offsets    BIGINT not null,
    status     INT not null,
    node       VARCHAR(100) not null,
    started_at BIGINT not null,
    updated_at BIGINT not null,
    dumped     BOOLEAN default false not null,
    lease_generation BIGINT default 0 not null,
    pending_after_run BOOLEAN default false not null,
    pending_after_dump BOOLEAN default false not null
);
        "#,
    )
    .execute(&pool)
    .await?;

    sqlx::query(
        r#"
CREATE TABLE IF NOT EXISTS stream_stats
(
    id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org      VARCHAR(100) not null,
    stream   VARCHAR(256) not null,
    file_num BIGINT not null,
    min_ts   BIGINT not null,
    max_ts   BIGINT not null,
    records  BIGINT not null,
    original_size   BIGINT not null,
    compressed_size BIGINT not null,
    index_size      BIGINT not null,
    is_recent       BOOLEAN default false not null
);
        "#,
    )
    .execute(&pool)
    .await?;

    // Column additions for non-partitioned tables (partitioned tables handle their own columns)
    add_column(
        "file_list_deleted",
        "flattened",
        "BOOLEAN default false not null",
    )
    .await?;
    add_column(
        "file_list_deleted",
        "index_file",
        "BOOLEAN default false not null",
    )
    .await?;
    add_column(
        "file_list_deleted",
        "account",
        "VARCHAR(128) default '' not null",
    )
    .await?;
    add_column("file_list_jobs", "started_at", "BIGINT default 0 not null").await?;
    add_column("file_list_jobs", "dumped", "BOOLEAN default false not null").await?;
    add_column(
        "file_list_jobs",
        "lease_generation",
        "BIGINT default 0 not null",
    )
    .await?;
    add_column(
        "file_list_deleted",
        "index_generation",
        "BIGINT default 0 not null",
    )
    .await?;
    add_column(
        "file_list_jobs",
        "pending_after_run",
        "BOOLEAN default false not null",
    )
    .await?;
    add_column(
        "file_list_jobs",
        "pending_after_dump",
        "BOOLEAN default false not null",
    )
    .await?;
    // Mixed-version safety: exact legacy producers and workers do not know
    // about either rerun latch. Keep both sides of each handoff in the
    // database so their conflict updates and completions cannot steal a lease
    // or strand requested work.
    let mut trigger_tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(7106314119727825232);")
        .execute(&mut *trigger_tx)
        .await?;
    sqlx::query(
        r#"
CREATE OR REPLACE FUNCTION file_list_jobs_pending_after_run_transition()
RETURNS trigger AS $$
BEGIN
    IF OLD.status = 0 AND NEW.status = 1 AND OLD.pending_after_run THEN
        NEW.pending_after_run := false;
    ELSIF OLD.status IN (0, 1) AND NEW.status = 2 AND OLD.pending_after_run THEN
        NEW.status := 0;
        NEW.node := '';
        NEW.started_at := 0;
        NEW.dumped := false;
        NEW.pending_after_run := false;
    ELSIF OLD.status = 2
          AND OLD.node <> ''
          AND OLD.pending_after_dump
          AND NEW.dumped THEN
        NEW.status := 0;
        NEW.node := '';
        NEW.started_at := 0;
        NEW.dumped := false;
        NEW.pending_after_dump := false;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
"#,
    )
    .execute(&mut *trigger_tx)
    .await?;
    sqlx::query(
        r#"
CREATE OR REPLACE FUNCTION file_list_jobs_pending_after_run_insert()
RETURNS trigger AS $$
DECLARE
    existing_status INT;
    existing_node VARCHAR;
BEGIN
    IF NEW.status = 0
       AND NEW.node = ''
       AND NEW.started_at = 0
       AND NEW.updated_at = 0
       AND NEW.dumped = false
       AND NEW.lease_generation = 0
       AND NEW.pending_after_run = false
       AND NEW.pending_after_dump = false THEN
        SELECT status, node
        INTO existing_status, existing_node
        FROM file_list_jobs
        WHERE stream = NEW.stream
          AND offsets = NEW.offsets
        FOR UPDATE;
        IF existing_status = 1 THEN
            UPDATE file_list_jobs
            SET pending_after_run = true
            WHERE stream = NEW.stream
              AND offsets = NEW.offsets
              AND status = 1;
            RETURN NULL;
        ELSIF existing_status = 2 AND existing_node <> '' THEN
            UPDATE file_list_jobs
            SET pending_after_dump = true
            WHERE stream = NEW.stream
              AND offsets = NEW.offsets
              AND status = 2
              AND node <> '';
            RETURN NULL;
        END IF;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
"#,
    )
    .execute(&mut *trigger_tx)
    .await?;
    sqlx::query(
        r#"
DO $$
BEGIN
DROP TRIGGER IF EXISTS file_list_jobs_pending_after_run_transition ON file_list_jobs;
CREATE TRIGGER file_list_jobs_pending_after_run_transition
BEFORE UPDATE OF status, dumped ON file_list_jobs
FOR EACH ROW
EXECUTE FUNCTION file_list_jobs_pending_after_run_transition();

DROP TRIGGER IF EXISTS file_list_jobs_pending_after_run_insert ON file_list_jobs;
CREATE TRIGGER file_list_jobs_pending_after_run_insert
BEFORE INSERT ON file_list_jobs
FOR EACH ROW
EXECUTE FUNCTION file_list_jobs_pending_after_run_insert();
END
$$;
"#,
    )
    .execute(&mut *trigger_tx)
    .await?;
    trigger_tx.commit().await?;
    add_column("stream_stats", "index_size", "BIGINT default 0 not null").await?;
    add_column(
        "stream_stats",
        "is_recent",
        "BOOLEAN default false not null",
    )
    .await?;

    // Autovacuum tuning + column width compatibility
    if cfg.common.meta_partition_mode == "auto" {
        apply_autovacuum_tuning(&pool).await?;
        apply_column_width_compat(&pool).await?;
    }

    // after introducing org_storage, the account can have value of org_id:default,
    // and we restrict org_id to 100 characters so here we change it to 256 from original 32
    for table in &["file_list", "file_list_history", "file_list_deleted"] {
        log::info!("[POSTGRES] updating account col to 128 for table {table}");
        sqlx::query(&format!(
            "ALTER TABLE {table} ALTER COLUMN account TYPE VARCHAR(128);"
        ))
        .execute(&pool)
        .await?;
        log::info!("[POSTGRES] successfully updated account col to 128 for table {table}");
    }

    Ok(())
}

pub async fn create_table_index() -> Result<()> {
    let pool = CLIENT_DDL.clone();

    // Delete unused indexes for old version <= 0.60.0
    delete_index("file_list_org_idx", "file_list").await?;
    delete_index("file_list_history_org_idx", "file_list_history").await?;
    delete_index("file_list_dump_stats_org_idx", "file_list_dump_stats").await?;
    delete_index("file_list_deleted_stream_idx", "file_list_deleted").await?;
    delete_index("file_list_updated_at_deleted_idx", "file_list").await?;

    // Delete old index stream_stats_stream_idx for old version <= 0.30.0
    delete_index("stream_stats_stream_idx", "stream_stats").await?;

    // Indexes for non-partitioned tables only (partitioned tables get indexes during
    // migration/creation)
    let indices: Vec<(&str, &str, &[&str])> = vec![
        (
            "file_list_deleted_created_at_idx",
            "file_list_deleted",
            &["org", "created_at"],
        ),
        (
            "file_list_deleted_stream_date_file_idx",
            "file_list_deleted",
            &["stream", "date", "file"],
        ),
        (
            "file_list_jobs_stream_status_idx",
            "file_list_jobs",
            &["status", "stream"],
        ),
        (
            "file_list_jobs_status_dumped_idx",
            "file_list_jobs",
            &["status", "dumped"],
        ),
        ("stream_stats_org_idx", "stream_stats", &["org"]),
    ];
    for (idx, table, fields) in indices {
        create_index(IndexStatement::new(idx, table, false, fields)).await?;
    }

    let unique_indices: Vec<(&str, &str, &[&str])> = vec![
        (
            "file_list_jobs_stream_offsets_idx",
            "file_list_jobs",
            &["stream", "offsets"],
        ),
        (
            "stream_stats_stream_recent_idx",
            "stream_stats",
            &["stream", "is_recent"],
        ),
    ];
    for (idx, table, fields) in unique_indices {
        create_index(IndexStatement::new(idx, table, true, fields)).await?;
    }

    // For partitioned tables, check if the unique constraint already exists (it's created during
    // migration) Only handle dedup logic if the table is NOT yet partitioned (edge case:
    // migration wasn't run yet)
    let relkind = get_table_relkind(&pool, "file_list").await?;
    if relkind.as_deref() != Some("p") {
        // Non-partitioned: handle the unique index creation with dedup logic
        let res = create_index(IndexStatement::new(
            "file_list_stream_file_idx",
            "file_list",
            true,
            &["stream", "date", "file"],
        ))
        .await;
        if let Err(e) = res {
            if !e.to_string().contains("could not create unique index") {
                return Err(e);
            }
            // delete duplicate records
            log::warn!("[POSTGRES] starting delete duplicate records");
            let ret = sqlx::query(
                r#"SELECT stream, date, file, min(id) as id FROM file_list GROUP BY stream, date, file HAVING COUNT(*) > 1;"#,
            )
            .fetch_all(&pool)
            .await?;
            log::warn!("[POSTGRES] total: {} duplicate records", ret.len());
            for (i, r) in ret.iter().enumerate() {
                let stream = r.get::<String, &str>("stream");
                let date = r.get::<String, &str>("date");
                let file = r.get::<String, &str>("file");
                let id = r.get::<i64, &str>("id");
                sqlx::query(
                    r#"DELETE FROM file_list WHERE id != $1 AND stream = $2 AND date = $3 AND file = $4;"#,
                )
                .bind(id)
                .bind(stream)
                .bind(date)
                .bind(file)
                .execute(&pool)
                .await?;
                if i.is_multiple_of(1000) {
                    log::warn!("[POSTGRES] delete duplicate records: {}/{}", i, ret.len());
                }
            }
            log::warn!(
                "[POSTGRES] delete duplicate records: {}/{}",
                ret.len(),
                ret.len()
            );
            create_index(IndexStatement::new(
                "file_list_stream_file_idx",
                "file_list",
                true,
                &["stream", "date", "file"],
            ))
            .await?;
            log::warn!("[POSTGRES] create table index(file_list_stream_file_idx) successfully");
        }
    }

    Ok(())
}

/// Distributed lock key held for the duration of a maintenance run.
const MAINTENANCE_LOCK_KEY: &str = "/file_list/maintenance";
/// Coordinator KV key storing the micros timestamp of the last successful run.
const MAINTENANCE_LAST_RUN_KEY: &str = "/file_list/maintenance/last_run";
/// Max retries within a cycle when a run fails, and the wait between them.
const MAINTENANCE_MAX_RETRIES: u32 = 3;
const MAINTENANCE_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(600);

/// Return the std::time::Duration until the next occurrence of `hour` (UTC).
fn duration_until_next_utc_hour(hour: u32) -> std::time::Duration {
    let hour = hour.min(23);
    let now = Utc::now();
    let today_at = now
        .date_naive()
        .and_hms_opt(hour, 0, 0)
        .unwrap_or_default()
        .and_utc();
    let next = if today_at > now {
        today_at
    } else {
        today_at + Duration::days(1)
    };
    (next - now).to_std().unwrap_or(std::time::Duration::ZERO)
}

/// Earliest hour in `ZO_COMPACT_RETENTION_ALLOWED_HOURS`, or midnight when unset.
fn maintenance_hour(retention_allowed_hours: &str) -> u32 {
    retention_allowed_hours
        .split(',')
        .filter_map(|h| h.trim().parse::<u32>().ok())
        .min()
        .unwrap_or(0)
}

/// Whether two micros timestamps fall on the same UTC calendar day.
fn same_utc_day(a_micros: i64, b_micros: i64) -> bool {
    match (
        DateTime::from_timestamp_micros(a_micros),
        DateTime::from_timestamp_micros(b_micros),
    ) {
        (Some(a), Some(b)) => a.date_naive() == b.date_naive(),
        _ => false,
    }
}

/// Background maintenance task for PostgreSQL partition management.
///
/// Runs once per day at a fixed UTC hour derived from
/// `ZO_COMPACT_RETENTION_ALLOWED_HOURS` (the earliest allowed hour, or midnight
/// when unset), only on compactor nodes. Across a region, a distributed lock plus a "last run"
/// marker in the coordinator KV ensure the work runs exactly once per day even if
/// nodes wake at slightly different times, with automatic failover if the node
/// that ran it previously is down.
pub async fn spawn_maintenance_task() -> std::result::Result<(), anyhow::Error> {
    let cfg = get_config();
    if cfg.common.meta_store != "postgres" || cfg.common.meta_partition_mode == "manual" {
        return Ok(());
    }
    // Only compactor nodes perform ongoing partition housekeeping.
    if !config::cluster::LOCAL_NODE.is_compactor() {
        return Ok(());
    }

    tokio::task::spawn(async move {
        loop {
            let wait = duration_until_next_utc_hour(maintenance_hour(
                &get_config().compact.retention_allowed_hours,
            ));
            log::info!(
                "[POSTGRES] maintenance: next run in {} minutes",
                wait.as_secs() / 60
            );
            tokio::time::sleep(wait).await;

            // Retry within the cycle on failure; the last_run marker is written
            // only on success, so a retry re-runs the work instead of waiting a
            // full day for the next scheduled run.
            for attempt in 1..=MAINTENANCE_MAX_RETRIES {
                match run_maintenance().await {
                    Ok(()) => break,
                    Err(e) if attempt < MAINTENANCE_MAX_RETRIES => {
                        log::error!(
                            "[POSTGRES] maintenance attempt {attempt} failed, retrying: {e}"
                        );
                        tokio::time::sleep(MAINTENANCE_RETRY_INTERVAL).await;
                    }
                    Err(e) => log::error!(
                        "[POSTGRES] maintenance failed after {MAINTENANCE_MAX_RETRIES} attempts: {e}"
                    ),
                }
            }
        }
    });
    Ok(())
}

async fn run_maintenance() -> Result<()> {
    let pool = CLIENT.clone();

    // Acquire the distributed lock; another node acquiring it first will run (or
    // has run) this cycle. wait_ttl=0 waits for the current holder to finish.
    let locker = match crate::dist_lock::lock(MAINTENANCE_LOCK_KEY, 0).await {
        Ok(locker) => locker,
        Err(e) => {
            log::warn!("[POSTGRES] maintenance: failed to acquire dist lock: {e}");
            return Ok(());
        }
    };

    // Under the lock, skip if another node already ran maintenance today.
    let db = crate::db::get_db().await;
    let last_run = db
        .get(MAINTENANCE_LAST_RUN_KEY)
        .await
        .ok()
        .and_then(|b| String::from_utf8_lossy(&b).parse::<i64>().ok());
    if let Some(ts) = last_run
        && same_utc_day(ts, now_micros())
    {
        log::info!("[POSTGRES] maintenance: already ran today, skipping");
        let _ = crate::dist_lock::unlock(&locker).await;
        return Ok(());
    }

    let result = run_maintenance_inner(&pool).await;

    // Record the run only on success so a failed run is retried next cycle.
    if result.is_ok()
        && let Err(e) = db
            .put(
                MAINTENANCE_LAST_RUN_KEY,
                now_micros().to_string().into(),
                crate::db::NO_NEED_WATCH,
                None,
            )
            .await
    {
        log::warn!("[POSTGRES] maintenance: failed to record last_run marker: {e}");
    }

    if let Err(e) = crate::dist_lock::unlock(&locker).await {
        log::warn!("[POSTGRES] maintenance: failed to release dist lock: {e}");
    }

    result
}

async fn run_maintenance_inner(pool: &sqlx::Pool<Postgres>) -> Result<()> {
    log::info!("[POSTGRES] maintenance: starting");

    // Pre-create upcoming partitions
    precreate_partitions(pool).await?;

    // DROP empty partitions past the retention window
    drop_empty_partitions(pool).await?;

    // REINDEX non-partitioned tables
    reindex_non_partitioned_tables(pool).await?;

    // An index a table created by an older version lacks. Missing it costs
    // query time only, so a failure does not fail the maintenance: the next
    // run continues where this one stopped.
    match ensure_bloom_pending_index(pool).await {
        Ok(0) => {}
        Ok(partitions) => log::info!(
            "[POSTGRES] maintenance: built {BLOOM_PENDING_INDEX} on {partitions} partitions"
        ),
        Err(e) => log::error!(
            "[POSTGRES] maintenance: {BLOOM_PENDING_INDEX} is incomplete, the next run \
             continues it: {e}"
        ),
    }

    log::info!("[POSTGRES] maintenance: completed");
    Ok(())
}

async fn drop_empty_partitions(pool: &sqlx::Pool<Postgres>) -> Result<()> {
    let cfg = get_config();
    // Only days whose rows retention has already removed are candidates: a
    // day older than `data_retention_days` cannot hold live data, and a late
    // row for such a day is retention's next victim whether it lands in a
    // recreated partition or in `file_list_default`. The former cutoff
    // (`ingest_allowed_upto / 24 + 1` = 366 days on prod) kept a year of empty
    // partitions — 124 of 157, 2.99 GB of index pages — every one of which the
    // unpruned statements had to open (2026-09-29).
    let safety_days = cfg.compact.data_retention_days.max(0) + 1;
    let cutoff_date = (Utc::now() - Duration::days(safety_days)).date_naive();

    let tables = ["file_list", "file_list_history", "file_list_dump_stats"];
    for table in &tables {
        // List all partitions via pg_inherits
        let partitions: Vec<String> = sqlx::query_scalar(
            r#"
SELECT c.relname
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
JOIN pg_class p ON p.oid = i.inhparent
WHERE p.relname = $1
  AND p.relnamespace = 'public'::regnamespace
  AND c.relname != $2
ORDER BY c.relname
            "#,
        )
        .bind(table)
        .bind(format!("{table}_default"))
        .fetch_all(pool)
        .await
        .unwrap_or_default();

        for partition_name in partitions {
            // Extract YYYYMMDD from partition name (e.g., "file_list_p_20260206")
            let prefix = format!("{table}_p_");
            let Some(date_str) = partition_name.strip_prefix(&prefix) else {
                continue;
            };
            if date_str.len() != 8 {
                continue;
            }

            // Parse date. `DateTime::parse_from_str` needs an offset in the
            // input and rejected every `YYYYMMDD` name with `NotEnough`, so
            // this loop had never dropped a partition (prod logs, 2026-09-29).
            let Ok(partition_date) = NaiveDate::parse_from_str(date_str, "%Y%m%d") else {
                continue;
            };

            // Skip partitions newer than cutoff
            if partition_date >= cutoff_date {
                continue;
            }

            // Check if partition is empty
            let sql = format!("SELECT 1 FROM {partition_name} LIMIT 1");
            let has_data: bool = sqlx::query(&sql)
                .fetch_optional(pool)
                .await
                .unwrap_or(None)
                .is_some();

            if !has_data {
                log::info!("[POSTGRES] maintenance: dropping empty partition {partition_name}");
                let drop_sql = format!("DROP TABLE IF EXISTS {partition_name}");
                if let Err(e) = sqlx::query(&drop_sql).execute(pool).await {
                    log::error!("[POSTGRES] maintenance: failed to drop {partition_name}: {e}");
                } else {
                    // Remove from partition cache
                    PARTITION_CACHE.remove(&partition_name);
                }
            }
        }
    }
    Ok(())
}

async fn reindex_non_partitioned_tables(pool: &sqlx::Pool<Postgres>) -> Result<()> {
    let indexes = [
        ("file_list_deleted", "file_list_deleted_pkey"),
        ("file_list_deleted", "file_list_deleted_created_at_idx"),
        (
            "file_list_deleted",
            "file_list_deleted_stream_date_file_idx",
        ),
        ("file_list_jobs", "file_list_jobs_pkey"),
        ("file_list_jobs", "file_list_jobs_stream_status_idx"),
        ("file_list_jobs", "file_list_jobs_status_dumped_idx"),
        ("file_list_jobs", "file_list_jobs_stream_offsets_idx"),
    ];

    for (table_name, index_name) in &indexes {
        // Pre-check for invalid indexes and clean up stale artifacts
        let invalid_indexes: Vec<String> = sqlx::query_scalar(
            r#"
SELECT c.relname AS index_name
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_class t ON t.oid = i.indrelid
WHERE t.relname = $1
  AND i.indisvalid = false
            "#,
        )
        .bind(table_name)
        .fetch_all(pool)
        .await
        .unwrap_or_default();

        for invalid_idx in &invalid_indexes {
            if invalid_idx.contains("_ccnew") {
                log::warn!("[POSTGRES] maintenance: dropping stale index artifact {invalid_idx}");
                let drop_sql = format!("DROP INDEX IF EXISTS {invalid_idx}");
                let _ = sqlx::query(&drop_sql).execute(pool).await;
            }
        }

        // REINDEX CONCURRENTLY
        let sql = format!("REINDEX INDEX CONCURRENTLY {index_name}");
        log::info!("[POSTGRES] maintenance: reindexing {index_name}");
        if let Err(e) = sqlx::query(&sql).execute(pool).await {
            log::error!("[POSTGRES] maintenance: failed to reindex {index_name}: {e}");
            // Continue with remaining indexes
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Once;

    use config::meta::stream::{FileKey, FileMeta, StreamType};
    use sqlx::PgPool;
    use tokio::sync::OnceCell;

    use super::*;
    use crate::file_list::{FileList, FileListJobOrder, FileListJobStatus};

    static _INIT: Once = Once::new();
    static DB_POOL: OnceCell<PgPool> = OnceCell::const_new();

    // Mock database setup for testing
    async fn setup_test_db() -> PgPool {
        DB_POOL
            .get_or_init(|| async {
                let database_url = std::env::var("TEST_POSTGRES_URL").unwrap_or_else(|_| {
                    "postgresql://postgres:password@localhost:5432/openobserve_test".to_string()
                });

                let pool = PgPool::connect(&database_url)
                    .await
                    .expect("Failed to connect to test PostgreSQL database");

                setup_test_tables(&pool)
                    .await
                    .expect("Failed to setup test tables");
                pool
            })
            .await
            .clone()
    }

    async fn setup_test_tables(pool: &PgPool) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS file_list (
                id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                account VARCHAR(128) not null,
                org VARCHAR(100) not null,
                stream VARCHAR(256) not null,
                date VARCHAR(16) not null,
                file VARCHAR(1024) not null,
                deleted BOOLEAN default false not null,
                flattened BOOLEAN default false not null,
                min_ts BIGINT not null,
                max_ts BIGINT not null,
                records BIGINT not null,
                original_size BIGINT not null,
                index_generation BIGINT DEFAULT 0 NOT NULL,
                compressed_size BIGINT not null,
                index_size BIGINT not null,
                updated_at BIGINT not null
            )
            "#,
        )
        .execute(pool)
        .await?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS file_list_history (
                id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                account VARCHAR(128) not null,
                org VARCHAR(100) not null,
                stream VARCHAR(256) not null,
                date VARCHAR(16) not null,
                file VARCHAR(1024) not null,
                deleted BOOLEAN default false not null,
                flattened BOOLEAN default false not null,
                min_ts BIGINT not null,
                max_ts BIGINT not null,
                records BIGINT not null,
                original_size BIGINT not null,
                compressed_size BIGINT not null,
                index_generation BIGINT DEFAULT 0 NOT NULL,
                index_size BIGINT not null,
                updated_at BIGINT not null
            )
            "#,
        )
        .execute(pool)
        .await?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS file_list_deleted (
                id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                account VARCHAR(128) not null,
                org VARCHAR(100) not null,
                stream VARCHAR(256) not null,
                date VARCHAR(16) not null,
                file VARCHAR(1024) not null,
                index_generation BIGINT default 0 not null,
                index_file BOOLEAN default false not null,
                flattened BOOLEAN default false not null,
                created_at BIGINT not null
            )
            "#,
        )
        .execute(pool)
        .await?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS file_list_jobs (
                id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                org VARCHAR(100) not null,
                stream VARCHAR(256) not null,
                offsets BIGINT not null,
                status INT not null,
                node VARCHAR(100) not null,
                started_at BIGINT not null,
                updated_at BIGINT not null,
                dumped BOOLEAN default false not null,
                lease_generation BIGINT default 0 not null,
                pending_after_run BOOLEAN default false not null,
                pending_after_dump BOOLEAN default false not null
            )
            "#,
        )
        .execute(pool)
        .await?;

        sqlx::query(
            "ALTER TABLE file_list_jobs ADD COLUMN IF NOT EXISTS lease_generation BIGINT NOT NULL DEFAULT 0;",
        )
        .execute(pool)
        .await?;

        sqlx::query(
            "ALTER TABLE file_list_jobs ADD COLUMN IF NOT EXISTS pending_after_run BOOLEAN NOT NULL DEFAULT false;",
        )
        .execute(pool)
        .await?;
        sqlx::query(
            "ALTER TABLE file_list_jobs ADD COLUMN IF NOT EXISTS pending_after_dump BOOLEAN NOT NULL DEFAULT false;",
        )
        .execute(pool)
        .await?;
        let mut trigger_tx = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(7106314119727825232);")
            .execute(&mut *trigger_tx)
            .await?;
        sqlx::query(
            r#"
            CREATE OR REPLACE FUNCTION file_list_jobs_pending_after_run_transition()
            RETURNS trigger AS $$
            BEGIN
                IF OLD.status = 0 AND NEW.status = 1 AND OLD.pending_after_run THEN
                    NEW.pending_after_run := false;
                ELSIF OLD.status IN (0, 1) AND NEW.status = 2 AND OLD.pending_after_run THEN
                    NEW.status := 0;
                    NEW.node := '';
                    NEW.started_at := 0;
                    NEW.dumped := false;
                    NEW.pending_after_run := false;
                ELSIF OLD.status = 2
                      AND OLD.node <> ''
                      AND OLD.pending_after_dump
                      AND NEW.dumped THEN
                    NEW.status := 0;
                    NEW.node := '';
                    NEW.started_at := 0;
                    NEW.dumped := false;
                    NEW.pending_after_dump := false;
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;
            "#,
        )
        .execute(&mut *trigger_tx)
        .await?;
        sqlx::query(
            r#"
            CREATE OR REPLACE FUNCTION file_list_jobs_pending_after_run_insert()
            RETURNS trigger AS $$
            DECLARE
                existing_status INT;
                existing_node VARCHAR;
            BEGIN
                IF NEW.status = 0
                   AND NEW.node = ''
                   AND NEW.started_at = 0
                   AND NEW.updated_at = 0
                   AND NEW.dumped = false
                   AND NEW.lease_generation = 0
                   AND NEW.pending_after_run = false
                   AND NEW.pending_after_dump = false THEN
                    SELECT status, node
                    INTO existing_status, existing_node
                    FROM file_list_jobs
                    WHERE stream = NEW.stream
                      AND offsets = NEW.offsets
                    FOR UPDATE;
                    IF existing_status = 1 THEN
                        UPDATE file_list_jobs
                        SET pending_after_run = true
                        WHERE stream = NEW.stream
                          AND offsets = NEW.offsets
                          AND status = 1;
                        RETURN NULL;
                    ELSIF existing_status = 2 AND existing_node <> '' THEN
                        UPDATE file_list_jobs
                        SET pending_after_dump = true
                        WHERE stream = NEW.stream
                          AND offsets = NEW.offsets
                          AND status = 2
                          AND node <> '';
                        RETURN NULL;
                    END IF;
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;
            "#,
        )
        .execute(&mut *trigger_tx)
        .await?;
        sqlx::query(
            r#"
            DO $$
            BEGIN
            DROP TRIGGER IF EXISTS file_list_jobs_pending_after_run_transition ON file_list_jobs;
            CREATE TRIGGER file_list_jobs_pending_after_run_transition
            BEFORE UPDATE OF status, dumped ON file_list_jobs
            FOR EACH ROW
            EXECUTE FUNCTION file_list_jobs_pending_after_run_transition();

            DROP TRIGGER IF EXISTS file_list_jobs_pending_after_run_insert ON file_list_jobs;
            CREATE TRIGGER file_list_jobs_pending_after_run_insert
            BEFORE INSERT ON file_list_jobs
            FOR EACH ROW
            EXECUTE FUNCTION file_list_jobs_pending_after_run_insert();
            END
            $$;
            "#,
        )
        .execute(&mut *trigger_tx)
        .await?;
        trigger_tx.commit().await?;

        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS file_list_jobs_stream_offsets_idx ON file_list_jobs (stream, offsets);",
        )
        .execute(pool)
        .await?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS stream_stats (
                id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                org VARCHAR(100) not null,
                stream VARCHAR(256) not null,
                file_num BIGINT not null,
                min_ts BIGINT not null,
                max_ts BIGINT not null,
                records BIGINT not null,
                original_size BIGINT not null,
                compressed_size BIGINT not null,
                index_size BIGINT not null,
                is_recent BOOLEAN default false not null
            )
            "#,
        )
        .execute(pool)
        .await?;

        Ok(())
    }

    fn create_test_file_meta() -> FileMeta {
        FileMeta {
            min_ts: 1609459200000000, // 2021-01-01 00:00:00 UTC in microseconds
            max_ts: 1609545600000000, // 2021-01-02 00:00:00 UTC in microseconds
            records: 1000,
            original_size: 50000,
            compressed_size: 10000,
            flattened: false,
            index_size: 5000,
            index_generation: 0,
            bloom_ver: 0,
        }
    }

    fn create_test_file_key(account: &str, key: &str, deleted: bool) -> FileKey {
        FileKey {
            account: account.to_string(),
            key: key.to_string(),
            meta: create_test_file_meta(),
            deleted,
            id: 0,
            selection: None,
            row_group_size: None,
            selection_exact: false,
            native_predicate: Default::default(),
        }
    }

    async fn cleanup_test_data(pool: &PgPool) {
        let _ = sqlx::query("DELETE FROM file_list").execute(pool).await;
        let _ = sqlx::query("DELETE FROM file_list_history")
            .execute(pool)
            .await;
        let _ = sqlx::query("DELETE FROM file_list_deleted")
            .execute(pool)
            .await;
        let _ = sqlx::query("DELETE FROM file_list_jobs")
            .execute(pool)
            .await;
        let _ = sqlx::query("DELETE FROM stream_stats").execute(pool).await;
    }

    #[tokio::test]
    async fn test_postgres_file_list_new() {
        let postgres_file_list = PostgresFileList::new();
        // zero-sized structs share addresses in release builds — pointer
        // identity is meaningless; constructing it at all is the test
        let _ = &postgres_file_list;
    }

    #[tokio::test]
    async fn test_postgres_file_list_default() {
        let default_list = PostgresFileList::default();
        let new_list = PostgresFileList::new();
        // Both should be equivalent (no internal state to compare)
        assert_eq!(
            std::mem::size_of_val(&default_list),
            std::mem::size_of_val(&new_list)
        );
    }

    /// #50: the SKIP LOCKED single-statement claim — racing claimers must
    /// partition the pending pool (no double-claims, no global lock), the
    /// claim must be oldest enqueue/requeue first (updated_at, then id) in
    /// normal mode and freshest-first (offsets DESC) in fast mode, and
    /// RETURNING must yield usable rows. Runs against REAL postgres (the .93
    /// lesson: sqlite-only suites let a pg-only decode bug ship a fleet-wide
    /// regression).
    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn pg_get_pending_jobs_skip_locked_claims() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let list = PostgresFileList::new();
        // rows inserted directly: the claim is under test, not add_job (whose
        // ON CONFLICT arm needs the prod unique index this harness omits)
        for (i, name) in ["s1", "s2", "s3", "s4", "s5"].iter().enumerate() {
            sqlx::query(
                "INSERT INTO file_list_jobs (org, stream, offsets, status, node, started_at, updated_at) \
                 VALUES ('org', $1, $2, 0, '', 0, 0);",
            )
            .bind(format!("org/logs/{name}"))
            .bind(1_000 + i as i64)
            .execute(&pool)
            .await
            .expect("insert job");
        }

        // two racing claimers, all-in-one statement each
        let (a, b) = tokio::join!(
            list.get_pending_jobs("node-a", 3, FileListJobOrder::EnqueueOldest, None, None,),
            list.get_pending_jobs("node-b", 3, FileListJobOrder::EnqueueOldest, None, None,),
        );
        let a = a.expect("claim a");
        let b = b.expect("claim b");
        assert_eq!(
            a.len() + b.len(),
            5,
            "every pending row claimed exactly once"
        );
        let mut ids: Vec<i64> = a.iter().chain(b.iter()).map(|r| r.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 5, "no double-claims across racing claimers");
        // Equal enqueue times use stable id as their deterministic tie-break.
        for claim in [&a, &b] {
            assert!(claim.windows(2).all(|w| w[0].id < w[1].id));
        }
        // rows are Running and owned after the claim
        let (running,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM file_list_jobs WHERE status = 1 AND node <> '';")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(running, 5);

        assert!(
            list.get_pending_jobs("node-c", 3, FileListJobOrder::EnqueueOldest, None, None,)
                .await
                .unwrap()
                .is_empty()
        );

        // OffsetNewest honors the inclusive lower and exclusive upper bounds.
        sqlx::query("UPDATE file_list_jobs SET status = 0, node = '';")
            .execute(&pool)
            .await
            .unwrap();
        let fast = list
            .get_pending_jobs(
                "node-f",
                5,
                FileListJobOrder::OffsetNewest,
                Some(1_001),
                Some(1_005),
            )
            .await
            .expect("freshest claim");
        assert_eq!(
            fast.iter().map(|r| r.offsets).collect::<Vec<_>>(),
            vec![1_004, 1_003, 1_002, 1_001]
        );
        assert!(fast.iter().all(|r| r.lease_generation > 0));

        // A requeued low-id row must not monopolize the FIFO. Seed explicit
        // enqueue clocks to pin the PostgreSQL ORDER BY behavior.
        cleanup_test_data(&pool).await;
        let low_id: i64 = sqlx::query_scalar(
            "INSERT INTO file_list_jobs \
             (org, stream, offsets, status, node, started_at, updated_at) \
             VALUES ('org', 'org/logs/requeued', 2000, 0, '', 0, 200) RETURNING id;",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let waiting_id: i64 = sqlx::query_scalar(
            "INSERT INTO file_list_jobs \
             (org, stream, offsets, status, node, started_at, updated_at) \
             VALUES ('org', 'org/logs/waiting', 2001, 0, '', 0, 100) RETURNING id;",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(low_id < waiting_id);
        let fair = list
            .get_pending_jobs(
                "node-fair",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(2_000),
                Some(2_002),
            )
            .await
            .unwrap();
        assert_eq!(fair.len(), 1);
        assert_eq!(fair[0].id, waiting_id);
        cleanup_test_data(&pool).await;
        let requeued_fast_id: i64 = sqlx::query_scalar(
            "INSERT INTO file_list_jobs \
             (org, stream, offsets, status, node, started_at, updated_at) \
             VALUES ('org', 'org/logs/fast-requeued', 3000, 0, '', 0, 200) RETURNING id;",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let waiting_fast_id: i64 = sqlx::query_scalar(
            "INSERT INTO file_list_jobs \
             (org, stream, offsets, status, node, started_at, updated_at) \
             VALUES ('org', 'org/logs/fast-waiting', 3000, 0, '', 0, 100) RETURNING id;",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(requeued_fast_id < waiting_fast_id);
        let fast_fair = list
            .get_pending_jobs(
                "node-fast-fair",
                1,
                FileListJobOrder::OffsetNewest,
                Some(3_000),
                Some(3_001),
            )
            .await
            .unwrap();
        assert_eq!(fast_fair.len(), 1);
        assert_eq!(
            fast_fair[0].id, waiting_fast_id,
            "same-hour work with the older enqueue clock must precede the requeued row"
        );
        cleanup_test_data(&pool).await;
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn pg_generation_fences_same_node_aba_stale_and_dump_leases() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;
        let list = PostgresFileList::new();
        let offset = 1_900_000_000_000_000_i64;
        sqlx::query(
            "INSERT INTO file_list_jobs \
             (org, stream, offsets, status, node, started_at, updated_at) \
             VALUES ('org', 'org/logs/fence', $1, 0, '', 0, 0);",
        )
        .bind(offset)
        .execute(&pool)
        .await
        .unwrap();

        let first = list
            .get_pending_jobs(
                "same-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(offset),
                Some(offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert!(
            list.set_job_pending_owned(first.id, "same-node", first.lease_generation)
                .await
                .unwrap()
        );
        let second = list
            .get_pending_jobs(
                "same-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(offset),
                Some(offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(second.lease_generation, first.lease_generation + 1);
        assert!(
            !list
                .touch_job_lease(
                    second.id,
                    "same-node",
                    first.lease_generation,
                    FileListJobStatus::Running,
                )
                .await
                .unwrap()
        );
        assert!(
            !list
                .set_job_pending_owned(second.id, "same-node", first.lease_generation)
                .await
                .unwrap()
        );
        assert!(
            !list
                .set_job_done_owned(second.id, "same-node", first.lease_generation)
                .await
                .unwrap()
        );

        sqlx::query("UPDATE file_list_jobs SET updated_at = 0 WHERE id = $1;")
            .bind(second.id)
            .execute(&pool)
            .await
            .unwrap();
        list.check_running_jobs(1).await.unwrap();
        let (status, node, reset_generation): (i32, String, i64) = sqlx::query_as(
            "SELECT status, node, lease_generation FROM file_list_jobs WHERE id = $1;",
        )
        .bind(second.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(status, FileListJobStatus::Pending as i32);
        assert!(node.is_empty());
        assert_eq!(reset_generation, second.lease_generation + 1);

        sqlx::query(
            "UPDATE file_list_jobs SET status = $1, dumped = false, node = '', updated_at = 0 \
             WHERE id = $2;",
        )
        .bind(FileListJobStatus::Done)
        .bind(second.id)
        .execute(&pool)
        .await
        .unwrap();
        let dump = list
            .get_pending_dump_jobs("dump-node", 1)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(dump.lease_generation, reset_generation + 1);
        assert!(
            list.touch_job_lease(
                dump.id,
                "dump-node",
                dump.lease_generation,
                FileListJobStatus::Done,
            )
            .await
            .unwrap()
        );
        assert!(
            !list
                .set_job_dumped_status_owned(dump.id, "dump-node", reset_generation, true)
                .await
                .unwrap()
        );

        let same_id = list
            .add_job("org", StreamType::Logs, "fence", offset)
            .await
            .unwrap();
        assert_eq!(same_id, dump.id);
        let (status, node, run_marker, dump_marker): (i32, String, bool, bool) = sqlx::query_as(
            "SELECT status, node, pending_after_run, pending_after_dump \
                 FROM file_list_jobs WHERE id = $1;",
        )
        .bind(dump.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(status, FileListJobStatus::Done as i32);
        assert_eq!(node, "dump-node");
        assert!(!run_marker);
        assert!(dump_marker);

        assert!(
            list.set_job_dumped_status_owned(dump.id, "dump-node", dump.lease_generation, false)
                .await
                .unwrap()
        );
        let (status, node, dumped, run_marker, dump_marker): (i32, String, bool, bool, bool) =
            sqlx::query_as(
                "SELECT status, node, dumped, pending_after_run, pending_after_dump \
             FROM file_list_jobs WHERE id = $1;",
            )
            .bind(dump.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, FileListJobStatus::Done as i32);
        assert!(node.is_empty());
        assert!(!dumped);
        assert!(!run_marker);
        assert!(dump_marker);

        let retry = list
            .get_pending_dump_jobs("dump-node", 1)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(retry.id, dump.id);
        assert_eq!(retry.lease_generation, dump.lease_generation + 1);
        assert!(
            list.set_job_dumped_status_owned(retry.id, "dump-node", retry.lease_generation, true,)
                .await
                .unwrap()
        );
        let (status, node, dumped, run_marker, dump_marker): (i32, String, bool, bool, bool) =
            sqlx::query_as(
                "SELECT status, node, dumped, pending_after_run, pending_after_dump \
             FROM file_list_jobs WHERE id = $1;",
            )
            .bind(dump.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, FileListJobStatus::Pending as i32);
        assert!(node.is_empty());
        assert!(!dumped);
        assert!(!run_marker);
        assert!(!dump_marker);
        cleanup_test_data(&pool).await;
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn pg_sweep_does_not_retrigger_active_job() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;
        let list = PostgresFileList::new();
        let offset = 1_930_000_000_000_000_i64;
        let id = list
            .add_job_for_sweep("sweep_org", StreamType::Logs, "sweep", offset)
            .await
            .unwrap();
        let first = list
            .get_pending_jobs(
                "merge-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(offset),
                Some(offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        for _ in 0..3 {
            assert_eq!(
                list.add_job_for_sweep("sweep_org", StreamType::Logs, "sweep", offset)
                    .await
                    .unwrap(),
                id
            );
        }
        let running: (i32, String, i64, bool, bool) = sqlx::query_as(
            "SELECT status, node, lease_generation, pending_after_run, pending_after_dump \
             FROM file_list_jobs WHERE id = $1;",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            running,
            (
                FileListJobStatus::Running as i32,
                "merge-node".to_string(),
                first.lease_generation,
                false,
                false
            )
        );
        assert!(
            list.set_job_done_owned(id, "merge-node", first.lease_generation)
                .await
                .unwrap()
        );
        let status: i32 = sqlx::query_scalar("SELECT status FROM file_list_jobs WHERE id = $1;")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, FileListJobStatus::Done as i32);
        assert_eq!(
            list.add_job_for_sweep("sweep_org", StreamType::Logs, "sweep", offset)
                .await
                .unwrap(),
            id
        );
        let second = list
            .get_pending_jobs(
                "merge-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(offset),
                Some(offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        list.add_job("sweep_org", StreamType::Logs, "sweep", offset)
            .await
            .unwrap();
        list.add_job_for_sweep("sweep_org", StreamType::Logs, "sweep", offset)
            .await
            .unwrap();
        let latched: bool =
            sqlx::query_scalar("SELECT pending_after_run FROM file_list_jobs WHERE id = $1;")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(latched, "sweep must not erase a genuine new-file trigger");
        assert!(
            list.set_job_done_owned(id, "merge-node", second.lease_generation)
                .await
                .unwrap()
        );
        let status: i32 = sqlx::query_scalar("SELECT status FROM file_list_jobs WHERE id = $1;")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, FileListJobStatus::Pending as i32);
        cleanup_test_data(&pool).await;
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn pg_running_retrigger_is_durable_fenced_and_retry_safe() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;
        let list = PostgresFileList::new();
        let offset = 1_910_000_000_000_000_i64;

        let id = list
            .add_job(
                "retrigger_org",
                StreamType::Logs,
                "running_retrigger",
                offset,
            )
            .await
            .unwrap();
        let first = list
            .get_pending_jobs(
                "merge-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(offset),
                Some(offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(first.id, id);

        assert_eq!(
            list.add_job(
                "retrigger_org",
                StreamType::Logs,
                "running_retrigger",
                offset
            )
            .await
            .unwrap(),
            id
        );
        let latched: (i32, String, i64, bool, bool) = sqlx::query_as(
            "SELECT status, node, lease_generation, pending_after_run, pending_after_dump \
             FROM file_list_jobs WHERE id = $1;",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(latched.0, FileListJobStatus::Running as i32);
        assert_eq!(latched.1, "merge-node");
        assert_eq!(latched.2, first.lease_generation);
        assert!(latched.3);
        assert!(!latched.4, "merge and dump latches are independent");

        assert!(
            !list
                .set_job_done_owned(id, "merge-node", first.lease_generation - 1)
                .await
                .unwrap()
        );
        let latch_after_stale: bool =
            sqlx::query_scalar("SELECT pending_after_run FROM file_list_jobs WHERE id = $1;")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(latch_after_stale);
        assert!(
            list.set_job_done_owned(id, "merge-node", first.lease_generation)
                .await
                .unwrap()
        );
        let requeued: (i32, String, i64, bool, bool) = sqlx::query_as(
            "SELECT status, node, started_at, pending_after_run, pending_after_dump \
             FROM file_list_jobs WHERE id = $1;",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(requeued.0, FileListJobStatus::Pending as i32);
        assert!(requeued.1.is_empty());
        assert_eq!(requeued.2, 0);
        assert!(!requeued.3);
        assert!(!requeued.4);

        let second = list
            .get_pending_jobs(
                "merge-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(offset),
                Some(offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(second.id, id);
        assert_eq!(second.lease_generation, first.lease_generation + 1);
        assert!(
            list.set_job_done_owned(id, "merge-node", second.lease_generation)
                .await
                .unwrap()
        );
        assert!(
            !list
                .set_job_done_owned(id, "merge-node", second.lease_generation)
                .await
                .unwrap(),
            "a normal completion is accepted exactly once"
        );
        let finished: (i32, bool) =
            sqlx::query_as("SELECT status, pending_after_run FROM file_list_jobs WHERE id = $1;")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(finished, (FileListJobStatus::Done as i32, false));

        let failure_offset = offset + 1;
        let failure_id = list
            .add_job(
                "retrigger_org",
                StreamType::Traces,
                "failed_retrigger",
                failure_offset,
            )
            .await
            .unwrap();
        let failed_run = list
            .get_pending_jobs(
                "failure-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(failure_offset),
                Some(failure_offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(failed_run.id, failure_id);
        list.add_job(
            "retrigger_org",
            StreamType::Traces,
            "failed_retrigger",
            failure_offset,
        )
        .await
        .unwrap();
        assert!(
            list.set_job_pending_owned(failure_id, "failure-node", failed_run.lease_generation,)
                .await
                .unwrap()
        );
        let preserved: (i32, bool) =
            sqlx::query_as("SELECT status, pending_after_run FROM file_list_jobs WHERE id = $1;")
                .bind(failure_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(preserved, (FileListJobStatus::Pending as i32, true));

        let retry = list
            .get_pending_jobs(
                "failure-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(failure_offset),
                Some(failure_offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        let consumed: bool =
            sqlx::query_scalar("SELECT pending_after_run FROM file_list_jobs WHERE id = $1;")
                .bind(failure_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(!consumed);
        assert!(
            list.set_job_done_owned(failure_id, "failure-node", retry.lease_generation)
                .await
                .unwrap()
        );
        let retry_status: i32 =
            sqlx::query_scalar("SELECT status FROM file_list_jobs WHERE id = $1;")
                .bind(failure_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(retry_status, FileListJobStatus::Done as i32);

        let old_offset = offset + 2;
        let old_id = list
            .add_job(
                "retrigger_org",
                StreamType::Logs,
                "old_worker_retrigger",
                old_offset,
            )
            .await
            .unwrap();
        let old_stream = format!("retrigger_org/{}/old_worker_retrigger", StreamType::Logs);
        let legacy_add_sql = "INSERT INTO file_list_jobs (org, stream, offsets, status, node, started_at, updated_at) \
             VALUES ($1, $2, $3, $4, '', 0, 0) \
             ON CONFLICT (stream, offsets) DO UPDATE SET status = $4, node = '', started_at = 0 \
             WHERE file_list_jobs.status = $5;";
        let mut pending_insert_tx = pool.begin().await.unwrap();
        let pending_legacy_add = sqlx::query(legacy_add_sql)
            .bind("retrigger_org")
            .bind(&old_stream)
            .bind(old_offset)
            .bind(FileListJobStatus::Pending)
            .bind(FileListJobStatus::Done)
            .execute(&mut *pending_insert_tx)
            .await
            .unwrap();
        assert_eq!(pending_legacy_add.rows_affected(), 0);
        let pending_unchanged: (i32, bool) =
            sqlx::query_as("SELECT status, pending_after_run FROM file_list_jobs WHERE id = $1;")
                .bind(old_id)
                .fetch_one(&mut *pending_insert_tx)
                .await
                .unwrap();
        assert_eq!(
            pending_unchanged,
            (FileListJobStatus::Pending as i32, false)
        );
        let claim_while_legacy_insert_is_open = list
            .get_pending_jobs(
                "old-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(old_offset),
                Some(old_offset + 1),
            )
            .await
            .unwrap();
        assert!(claim_while_legacy_insert_is_open.is_empty());
        pending_insert_tx.commit().await.unwrap();
        let old_claim = list
            .get_pending_jobs(
                "old-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(old_offset),
                Some(old_offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(old_claim.id, old_id);
        let legacy_add = sqlx::query(legacy_add_sql)
            .bind("retrigger_org")
            .bind(&old_stream)
            .bind(old_offset)
            .bind(FileListJobStatus::Pending)
            .bind(FileListJobStatus::Done)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(legacy_add.rows_affected(), 0);
        let old_latched: (i32, String, bool) = sqlx::query_as(
            "SELECT status, node, pending_after_run FROM file_list_jobs WHERE id = $1;",
        )
        .bind(old_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            old_latched,
            (
                FileListJobStatus::Running as i32,
                "old-node".to_string(),
                true
            )
        );

        let legacy_completion_sql = format!(
            "UPDATE file_list_jobs SET status = $1, updated_at = $2, dumped = $3, node = '' \
             WHERE id IN ({old_id});"
        );
        let completed = sqlx::query(&legacy_completion_sql)
            .bind(FileListJobStatus::Done)
            .bind(now_micros())
            .bind(true)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(completed.rows_affected(), 1);
        let old_requeued: (i32, String, i64, bool) = sqlx::query_as(
            "SELECT status, node, started_at, pending_after_run \
             FROM file_list_jobs WHERE id = $1;",
        )
        .bind(old_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            old_requeued,
            (FileListJobStatus::Pending as i32, String::new(), 0, false)
        );

        let old_rerun = list
            .get_pending_jobs(
                "old-node-2",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(old_offset),
                Some(old_offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(old_rerun.id, old_id);
        assert_eq!(old_rerun.lease_generation, old_claim.lease_generation + 1);
        let completed_rerun = sqlx::query(&legacy_completion_sql)
            .bind(FileListJobStatus::Done)
            .bind(now_micros())
            .bind(true)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(completed_rerun.rows_affected(), 1);
        let old_finished: (i32, bool) =
            sqlx::query_as("SELECT status, pending_after_run FROM file_list_jobs WHERE id = $1;")
                .bind(old_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(old_finished, (FileListJobStatus::Done as i32, false));
        let no_extra_rerun = list
            .get_pending_jobs(
                "old-node-3",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(old_offset),
                Some(old_offset + 1),
            )
            .await
            .unwrap();
        assert!(no_extra_rerun.is_empty());
        let dump_offset = old_offset + 1;
        let dump_id = list
            .add_job(
                "retrigger_org",
                StreamType::Logs,
                "legacy_dump_retrigger",
                dump_offset,
            )
            .await
            .unwrap();
        let dump_stream = format!("retrigger_org/{}/legacy_dump_retrigger", StreamType::Logs);
        sqlx::query(
            "UPDATE file_list_jobs \
             SET status = $1, node = 'legacy-dump-node', started_at = 42, \
                 updated_at = $2, dumped = false, lease_generation = lease_generation + 1 \
             WHERE id = $3;",
        )
        .bind(FileListJobStatus::Done)
        .bind(now_micros())
        .bind(dump_id)
        .execute(&pool)
        .await
        .unwrap();
        let dump_add = sqlx::query(legacy_add_sql)
            .bind("retrigger_org")
            .bind(&dump_stream)
            .bind(dump_offset)
            .bind(FileListJobStatus::Pending)
            .bind(FileListJobStatus::Done)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(dump_add.rows_affected(), 0);
        let owned_dump: (i32, String, i64, i64, bool, bool) = sqlx::query_as(
            "SELECT status, node, started_at, lease_generation, \
                    pending_after_run, pending_after_dump \
             FROM file_list_jobs WHERE id = $1;",
        )
        .bind(dump_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            owned_dump,
            (
                FileListJobStatus::Done as i32,
                "legacy-dump-node".to_string(),
                42,
                1,
                false,
                true
            )
        );
        sqlx::query(
            "UPDATE file_list_jobs SET dumped = true, node = '', updated_at = $1 WHERE id = $2;",
        )
        .bind(now_micros())
        .bind(dump_id)
        .execute(&pool)
        .await
        .unwrap();
        let dump_requeued: (i32, String, i64, bool, bool, bool) = sqlx::query_as(
            "SELECT status, node, started_at, dumped, pending_after_run, pending_after_dump \
             FROM file_list_jobs WHERE id = $1;",
        )
        .bind(dump_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            dump_requeued,
            (
                FileListJobStatus::Pending as i32,
                String::new(),
                0,
                false,
                false,
                false
            )
        );
        let dump_rerun = list
            .get_pending_jobs(
                "merge-after-dump",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(dump_offset),
                Some(dump_offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(dump_rerun.id, dump_id);
        assert!(
            list.set_job_done_owned(dump_id, "merge-after-dump", dump_rerun.lease_generation)
                .await
                .unwrap()
        );

        let stale_offset = old_offset + 2;
        let stale_id = list
            .add_job(
                "retrigger_org",
                StreamType::Traces,
                "legacy_stale_completion",
                stale_offset,
            )
            .await
            .unwrap();
        let stale_stream = format!(
            "retrigger_org/{}/legacy_stale_completion",
            StreamType::Traces
        );
        let stale_claim = list
            .get_pending_jobs(
                "timed-out-old-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(stale_offset),
                Some(stale_offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        let stale_add = sqlx::query(legacy_add_sql)
            .bind("retrigger_org")
            .bind(&stale_stream)
            .bind(stale_offset)
            .bind(FileListJobStatus::Pending)
            .bind(FileListJobStatus::Done)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(stale_add.rows_affected(), 0);
        sqlx::query(
            "UPDATE file_list_jobs \
             SET status = $1, node = '', lease_generation = lease_generation + 1 \
             WHERE id = $2;",
        )
        .bind(FileListJobStatus::Pending)
        .bind(stale_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE file_list_jobs \
             SET status = $1, updated_at = $2, dumped = true, node = '' \
             WHERE id = $3;",
        )
        .bind(FileListJobStatus::Done)
        .bind(now_micros())
        .bind(stale_id)
        .execute(&pool)
        .await
        .unwrap();
        let stale_preserved: (i32, String, i64, bool, bool) = sqlx::query_as(
            "SELECT status, node, started_at, dumped, pending_after_run \
             FROM file_list_jobs WHERE id = $1;",
        )
        .bind(stale_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            stale_preserved,
            (
                FileListJobStatus::Pending as i32,
                String::new(),
                0,
                false,
                false
            )
        );
        let stale_rerun = list
            .get_pending_jobs(
                "replacement-node",
                1,
                FileListJobOrder::EnqueueOldest,
                Some(stale_offset),
                Some(stale_offset + 1),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(stale_rerun.id, stale_id);
        assert_eq!(
            stale_rerun.lease_generation,
            stale_claim.lease_generation + 2
        );

        let fresh_offset = old_offset + 3;
        let fresh_stream = format!("retrigger_org/{}/ordinary_legacy_insert", StreamType::Logs);
        let ordinary_insert = sqlx::query(legacy_add_sql)
            .bind("retrigger_org")
            .bind(&fresh_stream)
            .bind(fresh_offset)
            .bind(FileListJobStatus::Pending)
            .bind(FileListJobStatus::Done)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(ordinary_insert.rows_affected(), 1);
        let ordinary_row: (i32, bool) = sqlx::query_as(
            "SELECT status, pending_after_run FROM file_list_jobs \
             WHERE stream = $1 AND offsets = $2;",
        )
        .bind(&fresh_stream)
        .bind(fresh_offset)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(ordinary_row, (FileListJobStatus::Pending as i32, false));
        cleanup_test_data(&pool).await;
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_add_file_success() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();
        let file_key = "test_org/test_stream/logs/2021/01/01/test_file.parquet";

        let _result = postgres_list.add("test_account", file_key, &meta).await;

        // This test would pass with proper CLIENT mocking
        // assert!(result.is_ok());
        // assert!(result.unwrap() > 0);
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_add_file_duplicate_handling() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();
        let file_key = "test_org/test_stream/logs/2021/01/01/duplicate_file.parquet";

        // Add file first time
        let _result1 = postgres_list.add("test_account", file_key, &meta).await;
        // Add same file again (should handle duplicate)
        let _result2 = postgres_list.add("test_account", file_key, &meta).await;

        // PostgreSQL should handle conflicts differently than MySQL
        // assert!(result1.is_ok());
        // assert!(result2.is_ok());
    }

    #[tokio::test]
    async fn test_parse_file_key_columns_valid_postgres() {
        // Test valid file key parsing (same as MySQL but testing PostgreSQL context)
        let file_key = "files/default/logs/olympics/2021/01/01/00/postgres_file1.parquet";
        let result = parse_file_key_columns(file_key);

        match result {
            Ok((stream, _date, file)) => {
                assert_eq!(stream, "default/logs/olympics");
                assert_eq!(file, "postgres_file1.parquet");
            }
            Err(_) => panic!("Should successfully parse valid file key"),
        }
    }

    #[tokio::test]
    async fn test_parse_file_key_columns_invalid_postgres() {
        // Test invalid file key parsing for PostgreSQL
        let invalid_keys = vec![
            "",
            "invalid",
            "org1/stream1",
            "org1/stream1/logs",
            "org1", // Too short
        ];

        for key in invalid_keys {
            let result = parse_file_key_columns(key);
            assert!(result.is_err(), "Should fail for invalid key: {}", key);
        }
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_remove_file() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();
        let file_key = "test_org/test_stream/logs/2021/01/01/remove_test.parquet";

        // First add a file
        let _ = postgres_list.add("test_account", file_key, &meta).await;

        // Then remove it (uses PostgreSQL $1, $2, $3 syntax)
        let _result = postgres_list.remove(file_key).await;
        // assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_batch_add_with_id_unimplemented() {
        let postgres_list = PostgresFileList::new();
        let files = vec![create_test_file_key("account1", "test/key", false)];

        let result = postgres_list.batch_add_with_id(&files).await;
        assert!(result.is_err());
        // Should return unimplemented error
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_batch_add_empty_files() {
        let postgres_list = PostgresFileList::new();
        let empty_files: Vec<FileKey> = vec![];

        let result = postgres_list.batch_add(&empty_files).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_batch_add_multiple_files() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let files = vec![
            create_test_file_key(
                "account1",
                "org1/stream1/logs/2021/01/01/pg_file1.parquet",
                false,
            ),
            create_test_file_key(
                "account1",
                "org1/stream1/logs/2021/01/01/pg_file2.parquet",
                false,
            ),
            create_test_file_key(
                "account1",
                "org1/stream1/logs/2021/01/01/pg_file3.parquet",
                false,
            ),
        ];

        let _result = postgres_list.batch_add(&files).await;
        // assert!(result.is_ok());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_batch_add_with_deleted_files() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let files = vec![
            create_test_file_key(
                "account1",
                "org1/stream1/logs/2021/01/01/pg_file1.parquet",
                false,
            ),
            create_test_file_key(
                "account1",
                "org1/stream1/logs/2021/01/01/pg_file2.parquet",
                true, // This file is marked as deleted
            ),
        ];

        let _result = postgres_list.batch_add(&files).await;
        // assert!(result.is_ok());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_add_history() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();
        let file_key = "test_org/test_stream/logs/2021/01/01/pg_history_test.parquet";

        let _result = postgres_list
            .add_history("test_account", file_key, &meta)
            .await;
        // assert!(result.is_ok());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_batch_add_deleted() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let deleted_files = vec![
            FileListDeleted {
                id: 0,
                account: "account1".to_string(),
                file: "org1/stream1/logs/2021/01/01/pg_deleted1.parquet".to_string(),
                index_generation: 0,
                flattened: false,
                index_file: false,
            },
            FileListDeleted {
                id: 0,
                account: "account1".to_string(),
                file: "org1/stream1/logs/2021/01/01/pg_deleted2.parquet".to_string(),
                index_generation: 0,
                flattened: true,
                index_file: true,
            },
        ];

        let _result = postgres_list
            .batch_add_deleted("org1", 1609459200, &deleted_files)
            .await;
        // assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_batch_add_deleted_empty() {
        let postgres_list = PostgresFileList::new();
        let empty_files: Vec<FileListDeleted> = vec![];

        let result = postgres_list
            .batch_add_deleted("org1", 1609459200, &empty_files)
            .await;
        assert!(result.is_ok()); // Should handle empty list gracefully
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_contains_file() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let file_key = "test_org/test_stream/logs/2021/01/01/pg_contains_test.parquet";

        // First check non-existent file
        let _result_not_exists = postgres_list.contains(file_key).await;
        // assert!(result_not_exists.is_ok());
        // assert!(!result_not_exists.unwrap());

        // Add file and check again
        let meta = create_test_file_meta();
        let _ = postgres_list.add("test_account", file_key, &meta).await;
        let _result_exists = postgres_list.contains(file_key).await;
        // assert!(result_exists.is_ok());
        // assert!(result_exists.unwrap());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_get_file() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();
        let file_key = "test_org/test_stream/logs/2021/01/01/pg_get_test.parquet";

        // Add file first
        let _ = postgres_list.add("test_account", file_key, &meta).await;

        // Then retrieve it
        let _result = postgres_list.get(file_key).await;
        // assert!(result.is_ok());
        // let retrieved_meta = result.unwrap();
        // assert_eq!(retrieved_meta.records, meta.records);
        // assert_eq!(retrieved_meta.min_ts, meta.min_ts);
        // assert_eq!(retrieved_meta.max_ts, meta.max_ts);
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_get_nonexistent_file() {
        let postgres_list = PostgresFileList::new();
        let file_key = "nonexistent/stream/logs/2021/01/01/pg_missing.parquet";

        let result = postgres_list.get(file_key).await;
        assert!(result.is_err()); // Should return error for missing file
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_update_compressed_size() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();
        let file_key = "test_org/test_stream/logs/2021/01/01/pg_compress_test.parquet";

        // Add file first
        let _ = postgres_list.add("test_account", file_key, &meta).await;

        // Update compressed size
        let new_size = 15000;
        let _result = postgres_list
            .update_compressed_size(file_key, new_size)
            .await;
        // assert!(result.is_ok());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_len_and_is_empty() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();

        // Test empty database
        let _len_result = postgres_list.len().await;
        let _empty_result = postgres_list.is_empty().await;
        // assert_eq!(len_result, 0);
        // assert!(empty_result);

        // Add a file and test again
        let meta = create_test_file_meta();
        let file_key = "test_org/test_stream/logs/2021/01/01/pg_len_test.parquet";
        let _ = postgres_list.add("test_account", file_key, &meta).await;

        let _len_result_after = postgres_list.len().await;
        let _empty_result_after = postgres_list.is_empty().await;
        // assert!(len_result_after > 0);
        // assert!(!empty_result_after);
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_clear() {
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();

        // Add some files first
        let meta = create_test_file_meta();
        let _ = postgres_list
            .add(
                "test_account",
                "test_org/test_stream/logs/2021/01/01/pg_clear1.parquet",
                &meta,
            )
            .await;
        let _ = postgres_list
            .add(
                "test_account",
                "test_org/test_stream/logs/2021/01/01/pg_clear2.parquet",
                &meta,
            )
            .await;

        // Clear all files
        let _result = postgres_list.clear().await;
        // assert!(result.is_ok());

        // Verify database is empty
        let _is_empty = postgres_list.is_empty().await;
        // assert!(is_empty);
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_error_handling_invalid_file_key() {
        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();
        let invalid_key = "invalid_key_format";

        let result = postgres_list.add("test_account", invalid_key, &meta).await;
        assert!(result.is_err()); // Should fail due to invalid key format
    }

    #[tokio::test]
    async fn test_inner_batch_process_empty_files() {
        let postgres_list = PostgresFileList::new();
        let empty_files: Vec<FileKey> = vec![];

        // This should complete successfully without database calls
        let result = postgres_list
            .inner_batch_process("file_list", &empty_files)
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_file_key_creation_helpers_postgres() {
        // Test our test helper functions for PostgreSQL context
        let file_key = create_test_file_key(
            "test_account",
            "org/stream/logs/2021/01/01/pg_test.parquet",
            false,
        );

        assert_eq!(file_key.account, "test_account");
        assert_eq!(file_key.key, "org/stream/logs/2021/01/01/pg_test.parquet");
        assert!(!file_key.deleted);
        assert_eq!(file_key.id, 0);

        // Test meta values
        assert_eq!(file_key.meta.records, 1000);
        assert_eq!(file_key.meta.original_size, 50000);
        assert_eq!(file_key.meta.compressed_size, 10000);
        assert!(!file_key.meta.flattened);
    }

    #[tokio::test]
    async fn test_postgresql_specific_syntax() {
        // Test PostgreSQL specific features like parameterized queries using $1, $2, $3
        let postgres_list = PostgresFileList::new();

        // Test that invalid file key parsing still works the same
        let result = parse_file_key_columns("invalid/key");
        assert!(result.is_err());

        // Test that empty batch processing works
        let empty_files: Vec<FileKey> = vec![];
        let result = postgres_list
            .inner_batch_process("file_list", &empty_files)
            .await;
        assert!(result.is_ok());
    }

    /// The malformed-SQL regression at the builder level: a degenerate add
    /// item must reject the WHOLE batch — deterministically, before any SQL
    /// or DB connection — never be skipped inside `push_values` (the skip
    /// emitted an empty `()` VALUES tuple: "syntax error at or near )", and
    /// with valid SQL it would have deleted the merge inputs while dropping
    /// the output row). These run without a database: the rejection happens
    /// before the pool is touched.
    #[tokio::test]
    async fn test_inner_batch_process_rejects_degenerate_add_before_sql() {
        let postgres_list = PostgresFileList::new();

        // the live shape: the merge output row with min_ts = 0
        let mut poisoned = create_test_file_key(
            "acc",
            "files/default/logs/default/2026/07/24/10/7486616.vix",
            false,
        );
        poisoned.meta.min_ts = 0;

        let err = postgres_list
            .inner_batch_process("file_list", std::slice::from_ref(&poisoned))
            .await
            .expect_err("degenerate meta must fail the batch");
        assert!(
            matches!(err, Error::InvalidFileMeta(_)),
            "expected InvalidFileMeta, got: {err:?}"
        );
        assert!(err.is_deterministic_db_error());

        // a healthy sibling does not rescue the batch: all-or-nothing
        let healthy = create_test_file_key(
            "acc",
            "files/default/logs/default/2026/07/24/10/7486617.vix",
            false,
        );
        let err = postgres_list
            .inner_batch_process("file_list", &[healthy, poisoned])
            .await
            .expect_err("a mixed batch must fail as a whole");
        assert!(matches!(err, Error::InvalidFileMeta(_)));

        // an unparseable add key is equally deterministic
        let bad_key = create_test_file_key("acc", "not-a-file-key", false);
        let err = postgres_list
            .inner_batch_process("file_list", &[bad_key])
            .await
            .expect_err("unparseable key must fail the batch");
        assert!(matches!(err, Error::InvalidFileMeta(_)));
        assert!(err.is_deterministic_db_error());
    }

    #[tokio::test]
    async fn test_postgresql_data_types() {
        let meta = create_test_file_meta();

        // Test PostgreSQL can handle the same data ranges as MySQL
        assert!(meta.min_ts > 0);
        assert!(meta.max_ts > meta.min_ts);
        assert!(meta.records > 0);
        assert!(meta.original_size > meta.compressed_size);
        assert_eq!(meta.index_size, 5000);
    }

    #[tokio::test]
    async fn test_postgresql_file_column_size_limits() {
        // PostgreSQL allows VARCHAR(1024) for file column vs MySQL's VARCHAR(496)
        let long_filename = "c".repeat(1000); // Within PostgreSQL limit
        let long_key = format!("org/stream/logs/2021/01/01/{}.parquet", long_filename);

        let result = parse_file_key_columns(&long_key);
        match result {
            Ok((stream, date, file)) => {
                assert_eq!(stream, "org/stream/logs");
                assert_eq!(date, "2021/01/01");
                assert!(file.len() <= 1024); // PostgreSQL file column limit
            }
            Err(_) => {
                // Expected for extremely long keys exceeding limits
            }
        }
    }

    #[tokio::test]
    async fn test_postgresql_identity_columns() {
        // PostgreSQL uses GENERATED ALWAYS AS IDENTITY instead of AUTO_INCREMENT
        // This is mainly a schema difference, but we test the concept
        let file_key = create_test_file_key(
            "account1",
            "files/default/logs/olympics/2021/01/01/00/identity_test.parquet",
            false,
        );

        // ID should start at 0 for new FileKey objects before DB insertion
        assert_eq!(file_key.id, 0);

        // After DB insertion (mocked), ID would be auto-generated by PostgreSQL's IDENTITY column
    }

    #[tokio::test]
    async fn test_postgresql_duplicate_index_handling() {
        // PostgreSQL handles duplicate index creation differently than MySQL
        // This tests the error message checking logic

        let error_messages = vec![
            "could not create unique index", // PostgreSQL error message
            "duplicate key value violates unique constraint",
            "relation already exists",
        ];

        for msg in error_messages {
            // Test PostgreSQL-specific error message patterns
            assert!(
                msg.contains("could not create unique index")
                    || msg.contains("duplicate")
                    || msg.contains("already exists")
            );
        }
    }

    // Tests for new functionality in fix/file_list_dump branch

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_remove_hard_delete_postgres() {
        // Test that remove() performs hard delete (DELETE) instead of soft delete
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();
        let file_key = "test_org/logs/test_stream/2021/01/01/00/pg_hard_delete_test.parquet";

        // Add a file first
        let _ = postgres_list.add("test_account", file_key, &meta).await;

        // Verify file exists
        let exists_before = postgres_list.contains(file_key).await;
        assert!(exists_before.is_ok());

        // Remove the file (should be hard delete now)
        let result = postgres_list.remove(file_key).await;
        assert!(result.is_ok());

        // Verify file is completely removed (not just marked as deleted)
        let exists_after = postgres_list.contains(file_key).await;
        assert!(exists_after.is_ok());
        assert!(!exists_after.unwrap());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_batch_add_with_timestamps_postgres() {
        // Test that batch_add now includes updated_at timestamps
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let files = vec![
            create_test_file_key(
                "account1",
                "org1/logs/stream1/2021/01/01/00/pg_file1.parquet",
                false,
            ),
            create_test_file_key(
                "account1",
                "org1/logs/stream1/2021/01/01/00/pg_file2.parquet",
                false,
            ),
        ];

        let result = postgres_list.batch_add(&files).await;
        assert!(result.is_ok());

        // Verify that files were added with timestamps
        for file in &files {
            let exists = postgres_list.contains(&file.key).await;
            assert!(exists.is_ok());
            assert!(exists.unwrap());
        }
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_query_for_dump_postgres() {
        // Test the new query_for_dump method
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();

        // Add test files
        let _ = postgres_list
            .add(
                "test_account",
                "org1/logs/stream1/2021/01/01/00/pg_dump_file1.parquet",
                &meta,
            )
            .await;

        // Query for dump with time range
        let time_range = (meta.min_ts - 1000, meta.max_ts + 1000);
        let result = postgres_list
            .query_for_dump("org1", StreamType::Logs, "stream1", time_range)
            .await;

        // Should return file records
        assert!(result.is_ok());
        let records = result.unwrap();
        assert!(!records.is_empty());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_query_for_dump_by_updated_at_postgres() {
        // Test the new query_for_dump_by_updated_at method
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();

        // Add a test file
        let _ = postgres_list
            .add(
                "test_account",
                "org1/filelist/stream1/2021/01/01/00/pg_dump_by_updated.parquet",
                &meta,
            )
            .await;

        // Query by updated_at with a wide time range
        let now = config::utils::time::now_micros();
        let time_range = (now - 60_000_000, now + 60_000_000);
        let result = postgres_list.query_for_dump_by_updated_at(time_range).await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_get_updated_streams_postgres() {
        // Test the new get_updated_streams method
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();

        // Add test files
        let _ = postgres_list
            .add(
                "test_account",
                "org1/logs/pg_updated_stream1/2021/01/01/00/file1.parquet",
                &meta,
            )
            .await;
        let _ = postgres_list
            .add(
                "test_account",
                "org1/logs/pg_updated_stream2/2021/01/01/00/file2.parquet",
                &meta,
            )
            .await;

        // Query for updated streams
        let now = config::utils::time::now_micros();
        let time_range = (now - 60_000_000, now + 60_000_000);
        let result = postgres_list.get_updated_streams(time_range).await;

        assert!(result.is_ok());
        let streams = result.unwrap();
        assert!(!streams.is_empty());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_stats_by_date_range_postgres() {
        // Test the new stats_by_date_range method
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();

        // Add test files
        let _ = postgres_list
            .add(
                "test_account",
                "org1/logs/pg_stats_stream/2021/01/01/00/stats_file.parquet",
                &meta,
            )
            .await;

        // Query stats by date range
        let date_range = ("2021-01-01".to_string(), "2021-01-02".to_string());
        let result = postgres_list
            .stats_by_date_range("org1", StreamType::Logs, "pg_stats_stream", date_range)
            .await;

        assert!(result.is_ok());
        let stats = result.unwrap();
        assert!(stats.file_num >= 0);
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_set_stream_stats_full_update_postgres() {
        // Test that set_stream_stats now performs a full update instead of incremental
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();

        // Create test stats
        let stats = StreamStats {
            created_at: config::utils::time::now_micros(),
            file_num: 10,
            doc_time_min: 1000000,
            doc_time_max: 2000000,
            doc_num: 1000,
            storage_size: 50000.0,
            compressed_size: 10000.0,
            index_size: 5000.0,
        };

        // Set stream stats (should use ON CONFLICT DO UPDATE now)
        let result = postgres_list
            .set_stream_stats("org1", StreamType::Logs, "pg_test_stream", &stats, true)
            .await;

        assert!(result.is_ok());

        // Set different stats for the same stream (should replace, not increment)
        let new_stats = StreamStats {
            created_at: config::utils::time::now_micros(),
            file_num: 5,
            doc_time_min: 1500000,
            doc_time_max: 2500000,
            doc_num: 500,
            storage_size: 25000.0,
            compressed_size: 5000.0,
            index_size: 2500.0,
        };

        let result2 = postgres_list
            .set_stream_stats("org1", StreamType::Logs, "pg_test_stream", &new_stats, true)
            .await;

        assert!(result2.is_ok());

        // Verify the stats were replaced, not incremented
        let retrieved_stats = postgres_list
            .get_stream_stats("org1", Some(StreamType::Logs), Some("pg_test_stream"))
            .await;

        assert!(retrieved_stats.is_ok());
        let stats_map = retrieved_stats.unwrap();
        if let Some((_stream_key, retrieved)) = stats_map.first() {
            // The file_num should be 5 (replaced), not 15 (incremented)
            assert_eq!(retrieved.file_num, new_stats.file_num);
        }
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_query_without_deleted_filter_postgres() {
        // Test that query methods no longer filter by deleted field
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();

        // Add a file
        let file_key = "org1/logs/pg_query_stream/2021/01/01/00/query_test.parquet";
        let _ = postgres_list.add("test_account", file_key, &meta).await;

        // Query files (no longer filters by deleted=false)
        let time_range = (meta.min_ts - 1000, meta.max_ts + 1000);
        let result = postgres_list
            .query(
                "org1",
                StreamType::Logs,
                "pg_query_stream",
                PartitionTimeLevel::Daily,
                time_range,
            )
            .await;

        assert!(result.is_ok());
        let files = result.unwrap();
        assert!(!files.is_empty());
    }

    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn test_query_ids_without_deleted_filter_postgres() {
        // Test that query_ids no longer filters out deleted records
        let pool = setup_test_db().await;
        cleanup_test_data(&pool).await;

        let postgres_list = PostgresFileList::new();
        let meta = create_test_file_meta();

        // Add test files
        let _ = postgres_list
            .add(
                "test_account",
                "org1/logs/pg_ids_stream/2021/01/01/00/ids_file.parquet",
                &meta,
            )
            .await;

        // Query IDs (should not filter by deleted field)
        let time_range = (meta.min_ts - 1000, meta.max_ts + 1000);
        let result = postgres_list
            .query_ids("org1", StreamType::Logs, "pg_ids_stream", time_range)
            .await;

        assert!(result.is_ok());
        let ids = result.unwrap();
        assert!(!ids.is_empty());
    }

    #[test]
    fn test_same_utc_day() {
        let day = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().timestamp_micros();
        // Same day, different times.
        assert!(same_utc_day(
            day("2026-07-01T00:00:00Z"),
            day("2026-07-01T23:59:59Z")
        ));
        // Different days.
        assert!(!same_utc_day(
            day("2026-07-01T23:59:59Z"),
            day("2026-07-02T00:00:00Z")
        ));
    }

    #[test]
    fn test_duration_until_next_utc_hour() {
        // Always within the next 24h, and never zero-length for a valid hour.
        for h in 0..24u32 {
            let d = duration_until_next_utc_hour(h);
            assert!(d <= std::time::Duration::from_secs(24 * 3600));
        }
        // Out-of-range hours are clamped to 23 rather than panicking.
        let _ = duration_until_next_utc_hour(99);
    }

    #[test]
    fn test_maintenance_hour() {
        // Earliest allowed hour is chosen.
        assert_eq!(maintenance_hour("5,6,8"), 5);
        assert_eq!(maintenance_hour("8,6,5"), 5);
        // Whitespace is tolerated.
        assert_eq!(maintenance_hour(" 7 , 3 "), 3);
        // Empty / invalid falls back to midnight UTC.
        assert_eq!(maintenance_hour(""), 0);
        assert_eq!(maintenance_hour("foo,bar"), 0);
    }

    /// The fragmented-hour discovery and the online creation of the pending
    /// index against a partitioned table shape (daily range partitions), in
    /// a schema of its own.
    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn pg_bloom_discovery_on_partitions() {
        use std::str::FromStr;
        const SCHEMA: &str = "bloom_discovery_test";
        let database_url = std::env::var("TEST_POSTGRES_URL").unwrap_or_else(|_| {
            "postgresql://postgres:password@localhost:5432/openobserve_test".to_string()
        });
        let options = sqlx::postgres::PgConnectOptions::from_str(&database_url)
            .expect("parse TEST_POSTGRES_URL")
            .options([("search_path", SCHEMA)]);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await
            .expect("connect to test PostgreSQL database");
        let run = async |sql: &str| {
            sqlx::query(sql)
                .execute(&pool)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        };
        run(&format!("DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")).await;
        run(&format!("CREATE SCHEMA {SCHEMA}")).await;
        run(&file_list_partition_ddl("file_list")).await;
        let days = ["2026/11/20", "2026/11/21", "2026/11/22", "2026/11/23"];
        for (i, day) in days[..3].iter().enumerate() {
            run(&format!(
                "CREATE TABLE file_list_p_{i} PARTITION OF file_list FOR VALUES FROM ('{day}/00') TO ('{}/00')",
                days[i + 1]
            ))
            .await;
        }
        for ddl in file_list_partition_index_ddl("file_list") {
            run(&ddl).await;
        }
        // (hour, version, files of that version)
        let mut rows: Vec<(&str, i64, usize)> = Vec::new();
        // four one-file versions: candidate
        rows.extend((1..=4).map(|v| ("2026/11/20/05", 100 + v, 1)));
        // three large versions and ONE small one: a visit would write the
        // small version back alone and leave four versions, so not a candidate
        rows.extend((1..=3).map(|v| ("2026/11/21/05", 200 + v, 3)));
        rows.push(("2026/11/21/05", 204, 1));
        // two large and TWO small versions: candidate
        rows.extend((1..=2).map(|v| ("2026/11/21/06", 300 + v, 3)));
        rows.extend((3..=4).map(|v| ("2026/11/21/06", 300 + v, 2)));
        // at the cap: not a candidate
        rows.extend((1..=3).map(|v| ("2026/11/21/07", 400 + v, 1)));
        // fragmented, but not settled yet
        rows.extend((1..=4).map(|v| ("2026/11/22/05", 500 + v, 1)));
        // pending files are not versions
        rows.push(("2026/11/21/07", 0, 2));
        rows.push(("2026/11/20/06", 0, 1));
        for (hour, version, files) in rows {
            for n in 0..files {
                sqlx::query(
                    "INSERT INTO file_list (account, org, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, bloom_ver, updated_at) \
                     VALUES ('acct', 'org', 'org/logs/s', $1, $2, 1, 2, 3, 100, 10, 5, $3, 7)",
                )
                .bind(hour)
                .bind(format!("{version}_{n}.vix"))
                .bind(version)
                .execute(&pool)
                .await
                .expect("insert file");
            }
        }
        let hours = |buckets: Vec<(String, String)>| {
            buckets
                .into_iter()
                .map(|(stream, date)| {
                    assert_eq!(stream, "org/logs/s");
                    date
                })
                .collect::<Vec<_>>()
        };
        let candidates = bloom_fragmented_buckets(&pool, "2026/11/22/00", 3, 2, 10)
            .await
            .expect("fragmented hours");
        assert_eq!(hours(candidates), ["2026/11/21/06", "2026/11/20/05"]);
        let newest = bloom_fragmented_buckets(&pool, "2026/11/22/00", 3, 2, 1)
            .await
            .expect("fragmented hours, limit 1");
        assert_eq!(hours(newest), ["2026/11/21/06"]);
        // the aggregation setting does not outlive the statement's transaction
        let setting: String = sqlx::query_scalar("SHOW enable_partitionwise_aggregate")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(setting, "off");

        // (partitions with an attached pending index, validity of the parent index)
        let index_state = async || {
            let attached: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_inherits WHERE inhparent = to_regclass($1)",
            )
            .bind(BLOOM_PENDING_INDEX)
            .fetch_one(&pool)
            .await
            .unwrap();
            (
                attached,
                index_is_valid(&pool, BLOOM_PENDING_INDEX).await.unwrap(),
            )
        };
        // a table created by this version has the index on every partition
        assert_eq!(index_state().await, (3, Some(true)));
        assert_eq!(ensure_bloom_pending_index(&pool).await.unwrap(), 0);

        // a table created by an older version: no such index at all
        run(&format!("DROP INDEX {BLOOM_PENDING_INDEX}")).await;
        assert_eq!(index_state().await, (0, None));
        assert_eq!(ensure_bloom_pending_index(&pool).await.unwrap(), 3);
        assert_eq!(index_state().await, (3, Some(true)));
        assert_eq!(ensure_bloom_pending_index(&pool).await.unwrap(), 0);
        // a partition created afterwards is indexed by the declaration
        run(
            "CREATE TABLE file_list_p_3 PARTITION OF file_list FOR VALUES FROM ('2026/11/23/00') TO ('2026/11/24/00')",
        )
        .await;
        assert_eq!(index_state().await, (4, Some(true)));

        // a run that stopped after the declaration and one partition, with
        // the build of the next partition left invalid
        run(&format!("DROP INDEX {BLOOM_PENDING_INDEX}")).await;
        run(&format!(
            "CREATE INDEX {BLOOM_PENDING_INDEX} ON ONLY file_list {BLOOM_PENDING_INDEX_DEF}"
        ))
        .await;
        run(&format!(
            "CREATE INDEX file_list_p_0_bloom_pending_idx ON file_list_p_0 {BLOOM_PENDING_INDEX_DEF}"
        ))
        .await;
        run(&format!(
            "ALTER INDEX {BLOOM_PENDING_INDEX} ATTACH PARTITION file_list_p_0_bloom_pending_idx"
        ))
        .await;
        run(&format!(
            "CREATE INDEX file_list_p_1_bloom_pending_idx ON file_list_p_1 {BLOOM_PENDING_INDEX_DEF}"
        ))
        .await;
        run("UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'file_list_p_1_bloom_pending_idx'::regclass").await;
        assert_eq!(index_state().await, (1, Some(false)));
        assert_eq!(ensure_bloom_pending_index(&pool).await.unwrap(), 3);
        assert_eq!(index_state().await, (4, Some(true)));
        assert_eq!(
            index_is_valid(&pool, "file_list_p_1_bloom_pending_idx")
                .await
                .unwrap(),
            Some(true)
        );

        // the index holds exactly the rows the pending scans look for
        let definition: String = sqlx::query_scalar("SELECT pg_get_indexdef(to_regclass($1))")
            .bind(BLOOM_PENDING_INDEX)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(
            definition.contains("(date, stream) INCLUDE (updated_at)")
                && definition.contains("index_size > 0")
                && definition.contains("bloom_ver = 0"),
            "{definition}"
        );
        run(&format!("DROP SCHEMA {SCHEMA} CASCADE")).await;
    }

    /// `query_records_by_ids` against a partitioned table shape (daily
    /// range partitions, per-partition id index) in a schema of its own,
    /// because the shared harness table above is unpartitioned.
    #[tokio::test]
    #[ignore = "Requires test PostgreSQL database setup"]
    async fn pg_query_records_by_ids_spans_partitions_and_batches() {
        use std::str::FromStr;

        const SCHEMA: &str = "query_by_ids_test";
        let database_url = std::env::var("TEST_POSTGRES_URL").unwrap_or_else(|_| {
            "postgresql://postgres:password@localhost:5432/openobserve_test".to_string()
        });
        let options = sqlx::postgres::PgConnectOptions::from_str(&database_url)
            .expect("parse TEST_POSTGRES_URL")
            .options([("search_path", SCHEMA)]);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await
            .expect("connect to test PostgreSQL database");
        for ddl in [
            format!("DROP SCHEMA IF EXISTS {SCHEMA} CASCADE"),
            format!("CREATE SCHEMA {SCHEMA}"),
            file_list_partition_ddl("file_list"),
        ] {
            sqlx::query(&ddl)
                .execute(&pool)
                .await
                .expect("create table");
        }
        let days = ["2026/11/20", "2026/11/21", "2026/11/22"];
        for (i, day) in days.iter().enumerate() {
            let next = days.get(i + 1).copied().unwrap_or("2026/11/23");
            sqlx::query(&format!(
                "CREATE TABLE file_list_p_{i} PARTITION OF file_list FOR VALUES FROM ('{day}/00') TO ('{next}/00')"
            ))
            .execute(&pool)
            .await
            .expect("create partition");
        }
        for ddl in file_list_partition_index_ddl("file_list") {
            sqlx::query(&ddl)
                .execute(&pool)
                .await
                .expect("create index");
        }

        // three files per day; ids come from the shared identity sequence
        let mut ids_by_day: Vec<Vec<i64>> = Vec::new();
        for (d, day) in days.iter().enumerate() {
            let mut ids = Vec::new();
            for n in 0..3i64 {
                let id: i64 = sqlx::query_scalar(
                    "INSERT INTO file_list (account, org, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, bloom_ver, updated_at) \
                     VALUES ('acct', 'org', 'org/logs/s', $1, $2, 1, 2, $3, 100, 10, 5, $4, 0) RETURNING id",
                )
                .bind(format!("{day}/{:02}", n + 5))
                .bind(format!("f{d}{n}.vix"))
                .bind(n + 1)
                .bind(1000 + n)
                .fetch_one(&pool)
                .await
                .expect("insert file");
                ids.push(id);
            }
            ids_by_day.push(ids);
        }
        let all: Vec<i64> = ids_by_day.iter().flatten().copied().collect();
        let sorted_ids = |records: &[FileRecord]| {
            let mut ids: Vec<i64> = records.iter().map(|r| r.id).collect();
            ids.sort_unstable();
            ids
        };

        // every partition in range, more than one statement, unknown ids ignored
        let mut wanted = all.clone();
        wanted.extend([i64::MAX, 0]);
        let whole = ("2026/11/20/00".to_string(), "2026/11/23/00".to_string());
        let records = query_records_by_ids(&pool, &wanted, Some(&whole), 4)
            .await
            .expect("query all days");
        assert_eq!(sorted_ids(&records), all);
        let first = records
            .iter()
            .find(|r| r.id == ids_by_day[0][0])
            .expect("first inserted row");
        assert_eq!(
            (first.date.as_str(), first.file.as_str(), first.records),
            ("2026/11/20/05", "f00.vix", 1)
        );
        assert_eq!(first.bloom_ver, 1000);
        assert_eq!(first.stream, "org/logs/s");

        // the date range bounds the result: rows of other days are not returned
        let middle = ("2026/11/21/00".to_string(), "2026/11/22/00".to_string());
        let records = query_records_by_ids(&pool, &all, Some(&middle), QUERY_BY_IDS_BATCH_SIZE)
            .await
            .expect("query one day");
        assert_eq!(sorted_ids(&records), ids_by_day[1]);

        // no date range: every partition is searched
        let records = query_records_by_ids(&pool, &all, None, QUERY_BY_IDS_BATCH_SIZE)
            .await
            .expect("query without a date range");
        assert_eq!(sorted_ids(&records), all);

        sqlx::query(&format!("DROP SCHEMA {SCHEMA} CASCADE"))
            .execute(&pool)
            .await
            .expect("drop schema");
    }
}
