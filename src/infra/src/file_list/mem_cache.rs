// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! Bounded in-memory `file_id -> FileKey` cache for distributed follower nodes.
//!
//! In distributed mode (`!local_mode`), `LOCAL_CACHE` previously routed
//! `query_by_ids` / `batch_add_with_id` through disk-backed SQLite using
//! 1,000-element dynamic `IN (...)` literals, causing 1–5.5 s hydration stalls
//! on ~20k cached IDs even with 0 remote Postgres queries. This wrapper keeps
//! the hot ID lookup/invalidation path entirely in a byte-bounded `moka` cache
//! while preserving SQLite persistence for `local_mode` and `file_list_deleted`.

use std::{collections::HashMap as stdHashMap, sync::Arc};

use async_trait::async_trait;
use config::{
    get_config,
    meta::stream::{
        FileKey, FileListBookKeepMode, FileListDeleted, FileMeta, PartitionTimeLevel, StreamStats,
        StreamType,
    },
    utils::time::now_micros,
};
use hashbrown::HashMap;
use moka::{notification::RemovalCause, sync::Cache};
use parking_lot::RwLock;

use super::{
    DumpJobRecord, FileId, FileIdWithFile, FileList, FileListJobOrder, FileListJobStatus,
    FileRecord, MergeJobRecord,
};
use crate::errors::Result;

/// 128 MiB cap (~350k–450k `FileKey` entries, >10x a single querier's working set).
pub(crate) const DEFAULT_MEM_CACHE_MAX_BYTES: u64 = 128 * 1024 * 1024;
const ENTRY_BASE_OVERHEAD_BYTES: u32 = 256;

#[derive(Clone, Debug)]
struct CachedFileEntry {
    file: Arc<FileKey>,
    inserted_at: i64,
}

fn entry_weight(entry: &CachedFileEntry) -> u32 {
    let dynamic = entry.file.key.len().saturating_add(entry.file.account.len());
    ENTRY_BASE_OVERHEAD_BYTES.saturating_add(u32::try_from(dynamic).unwrap_or(u32::MAX))
}

/// Self-contained bounded in-memory `id -> FileKey` cache with reverse
/// `key -> id` index cleaned automatically on eviction.
pub struct MemoryFileIdCache {
    by_id: Cache<i64, CachedFileEntry>,
    key_to_id: Arc<RwLock<HashMap<Arc<str>, i64>>>,
}

impl MemoryFileIdCache {
    pub fn new(max_bytes: u64) -> Self {
        let key_to_id: Arc<RwLock<HashMap<Arc<str>, i64>>> = Arc::new(RwLock::new(HashMap::new()));
        let rev = Arc::clone(&key_to_id);
        let by_id = Cache::builder()
            .max_capacity(max_bytes)
            .weigher(|_k: &i64, v: &CachedFileEntry| entry_weight(v))
            .support_invalidation_closures()
            .eviction_listener(move |id: Arc<i64>, entry: CachedFileEntry, cause| {
                // Replacing an existing id (e.g. update_compressed_size or repeat
                // batch_add_with_id) keeps the same (id, key) live in `by_id`;
                // removing `key_to_id` here would silently break future remove_by_key.
                if cause == RemovalCause::Replaced {
                    return;
                }
                let mut map = rev.write();
                if map.get(entry.file.key.as_str()).copied() == Some(*id) {
                    map.remove(entry.file.key.as_str());
                }
            })
            .build();
        Self { by_id, key_to_id }
    }

    pub fn query_by_ids(&self, ids: &[i64]) -> Vec<FileKey> {
        let mut out = Vec::with_capacity(ids.len());
        for &id in ids {
            if let Some(entry) = self.by_id.get(&id) {
                out.push((*entry.file).clone());
            }
        }
        out
    }

    pub fn batch_add_with_id(&self, files: &[FileKey]) {
        self.batch_add_with_id_at(files, now_micros());
    }

    fn batch_add_with_id_at(&self, files: &[FileKey], inserted_at: i64) {
        if files.is_empty() {
            return;
        }
        {
            let mut rev = self.key_to_id.write();
            for file in files {
                if file.id > 0 {
                    rev.insert(Arc::from(file.key.as_str()), file.id);
                }
            }
        }
        for file in files {
            if file.id <= 0 {
                continue;
            }
            let entry = CachedFileEntry {
                file: Arc::new(file.clone()),
                inserted_at,
            };
            self.by_id.insert(file.id, entry);
        }
    }

    pub fn remove_by_key(&self, file_key: &str) {
        let id = self.key_to_id.write().remove(file_key);
        if let Some(id) = id {
            self.by_id.invalidate(&id);
        }
    }

    pub fn update_compressed_size(&self, file_key: &str, size: i64) {
        let id = self.key_to_id.read().get(file_key).copied();
        if let Some(id) = id
            && let Some(entry) = self.by_id.get(&id)
        {
            let mut updated = (*entry.file).clone();
            updated.meta.compressed_size = size;
            self.by_id.insert(
                id,
                CachedFileEntry {
                    file: Arc::new(updated),
                    inserted_at: entry.inserted_at,
                },
            );
        }
    }

    pub fn clean_by_min_update_at(&self, min_update_at: i64) {
        let _ = self
            .by_id
            .invalidate_entries_if(move |_id, entry| entry.inserted_at < min_update_at);
        self.by_id.run_pending_tasks();
    }

    pub fn clear(&self) {
        self.by_id.invalidate_all();
        self.key_to_id.write().clear();
        self.by_id.run_pending_tasks();
    }

    #[cfg(test)]
    fn entry_count(&self) -> u64 {
        self.by_id.run_pending_tasks();
        self.by_id.entry_count()
    }
}

/// Local cache wrapper around `SqliteFileList`.
///
/// In `local_mode`, delegates every operation directly to the SQLite authority.
/// In distributed mode (`!local_mode`), intercepts follower `file_id -> FileKey`
/// lookups, inserts, invalidations, size updates, and GC in RAM while keeping
/// SQLite for `file_list_deleted` WAL persistence and schema creation.
pub struct CachedLocalFileList<B: FileList> {
    mem: MemoryFileIdCache,
    backend: B,
}

impl<B: FileList> CachedLocalFileList<B> {
    pub fn new(backend: B) -> Self {
        Self {
            mem: MemoryFileIdCache::new(DEFAULT_MEM_CACHE_MAX_BYTES),
            backend,
        }
    }

    #[inline]
    fn use_mem_cache() -> bool {
        !get_config().common.local_mode
    }
}

#[async_trait]
impl<B: FileList> FileList for CachedLocalFileList<B> {
    async fn health_check(&self) -> Result<()> {
        self.backend.health_check().await
    }
    async fn create_table(&self) -> Result<()> {
        self.backend.create_table().await
    }
    async fn create_table_index(&self) -> Result<()> {
        self.backend.create_table_index().await
    }
    async fn add(&self, account: &str, file: &str, meta: &FileMeta) -> Result<i64> {
        self.backend.add(account, file, meta).await
    }
    async fn add_history(&self, account: &str, file: &str, meta: &FileMeta) -> Result<i64> {
        self.backend.add_history(account, file, meta).await
    }
    async fn remove(&self, file: &str) -> Result<()> {
        if Self::use_mem_cache() {
            self.mem.remove_by_key(file);
            return Ok(());
        }
        self.backend.remove(file).await
    }
    async fn retire_files(
        &self,
        expected: &[FileKey],
        mode: FileListBookKeepMode,
        created_at: i64,
    ) -> Result<()> {
        if Self::use_mem_cache() {
            for f in expected {
                self.mem.remove_by_key(&f.key);
            }
        }
        self.backend.retire_files(expected, mode, created_at).await
    }
    async fn batch_add(&self, files: &[FileKey]) -> Result<()> {
        self.backend.batch_add(files).await
    }
    async fn batch_add_with_id(&self, files: &[FileKey]) -> Result<()> {
        if Self::use_mem_cache() {
            self.mem.batch_add_with_id(files);
            return Ok(());
        }
        self.backend.batch_add_with_id(files).await
    }
    async fn batch_add_history(&self, files: &[FileKey]) -> Result<()> {
        self.backend.batch_add_history(files).await
    }
    async fn update_dump_records(
        &self,
        dump_file: &FileKey,
        expected: &[(i64, i64, i64, String)],
    ) -> Result<()> {
        self.backend.update_dump_records(dump_file, expected).await
    }
    async fn batch_process(&self, files: &[FileKey]) -> Result<()> {
        self.backend.batch_process(files).await
    }
    async fn batch_add_deleted(
        &self,
        org_id: &str,
        created_at: i64,
        files: &[FileListDeleted],
    ) -> Result<()> {
        self.backend
            .batch_add_deleted(org_id, created_at, files)
            .await
    }
    async fn batch_remove_deleted(&self, files: &[FileKey]) -> Result<()> {
        self.backend.batch_remove_deleted(files).await
    }
    async fn get(&self, file: &str) -> Result<FileMeta> {
        self.backend.get(file).await
    }
    async fn get_index_coverage_file(&self, file: &FileKey) -> Result<Option<FileKey>> {
        self.backend.get_index_coverage_file(file).await
    }
    async fn contains(&self, file: &str) -> Result<bool> {
        self.backend.contains(file).await
    }
    async fn update_compressed_size(&self, file: &str, size: i64) -> Result<()> {
        if Self::use_mem_cache() {
            self.mem.update_compressed_size(file, size);
            return Ok(());
        }
        self.backend.update_compressed_size(file, size).await
    }
    async fn stage_index_generation(&self, file: &FileKey, retired_at: i64) -> Result<i64> {
        self.backend.stage_index_generation(file, retired_at).await
    }
    async fn publish_index_generation(
        &self,
        file: &FileKey,
        new_index_size: i64,
        new_generation: i64,
        retired_at: i64,
    ) -> Result<bool> {
        if Self::use_mem_cache() {
            self.mem.remove_by_key(&file.key);
        }
        self.backend
            .publish_index_generation(file, new_index_size, new_generation, retired_at)
            .await
    }
    async fn update_bloom_ver(&self, expected: &[(i64, i64, i64)], bloom_ver: i64) -> Result<u64> {
        self.backend.update_bloom_ver(expected, bloom_ver).await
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
        self.backend
            .update_bloom_ver_from(org_id, stream_type, stream_name, date, expected, from, to)
            .await
    }
    async fn bloom_ver_referenced(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date: &str,
        bloom_ver: i64,
    ) -> Result<bool> {
        self.backend
            .bloom_ver_referenced(org_id, stream_type, stream_name, date, bloom_ver)
            .await
    }
    async fn list(&self) -> Result<Vec<FileKey>> {
        self.backend.list().await
    }
    async fn query(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        time_level: PartitionTimeLevel,
        time_range: (i64, i64),
    ) -> Result<Vec<FileKey>> {
        self.backend
            .query(org_id, stream_type, stream_name, time_level, time_range)
            .await
    }
    async fn query_for_merge(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date_range: (String, String),
        include_oversize: bool,
    ) -> Result<Vec<FileKey>> {
        self.backend
            .query_for_merge(org_id, stream_type, stream_name, date_range, include_oversize)
            .await
    }
    async fn query_for_dump(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        time_range: (i64, i64),
    ) -> Result<Vec<FileRecord>> {
        self.backend
            .query_for_dump(org_id, stream_type, stream_name, time_range)
            .await
    }
    async fn query_for_dump_by_updated_at(&self, time_range: (i64, i64)) -> Result<Vec<FileRecord>> {
        self.backend
            .query_for_dump_by_updated_at(time_range)
            .await
    }
    async fn query_for_bloom(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date: &str,
    ) -> Result<Vec<FileRecord>> {
        self.backend
            .query_for_bloom(org_id, stream_type, stream_name, date)
            .await
    }
    async fn query_bloom_pending_buckets(
        &self,
        before_date: &str,
        limit: i64,
    ) -> Result<Vec<(String, String)>> {
        self.backend
            .query_bloom_pending_buckets(before_date, limit)
            .await
    }
    async fn query_bloom_aged_pending_buckets(
        &self,
        before_date: &str,
        aged_before: i64,
        limit: i64,
    ) -> Result<Vec<(String, String)>> {
        self.backend
            .query_bloom_aged_pending_buckets(before_date, aged_before, limit)
            .await
    }
    async fn query_bloom_fragmented_buckets(
        &self,
        before_date: &str,
        max_versions: i64,
        small_members: i64,
        limit: i64,
    ) -> Result<Vec<(String, String)>> {
        self.backend
            .query_bloom_fragmented_buckets(before_date, max_versions, small_members, limit)
            .await
    }
    async fn query_bloom_heal_candidates(
        &self,
        before_date: &str,
        before_ver: i64,
        limit: i64,
    ) -> Result<Vec<(String, String, i64)>> {
        self.backend
            .query_bloom_heal_candidates(before_date, before_ver, limit)
            .await
    }
    async fn query_by_ids(
        &self,
        ids: &[i64],
        time_range: Option<(i64, i64)>,
    ) -> Result<Vec<FileKey>> {
        if Self::use_mem_cache() {
            return Ok(self.mem.query_by_ids(ids));
        }
        self.backend.query_by_ids(ids, time_range).await
    }
    async fn query_ids(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        time_range: (i64, i64),
    ) -> Result<Vec<FileId>> {
        self.backend
            .query_ids(org_id, stream_type, stream_name, time_range)
            .await
    }
    async fn query_ids_with_file(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        time_range: (i64, i64),
    ) -> Result<Vec<FileIdWithFile>> {
        self.backend
            .query_ids_with_file(org_id, stream_type, stream_name, time_range)
            .await
    }
    async fn query_ids_by_files(&self, files: &[FileKey]) -> Result<stdHashMap<String, i64>> {
        self.backend.query_ids_by_files(files).await
    }
    async fn query_old_data_hours(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        time_range: (i64, i64),
        include_lone_unindexed: bool,
    ) -> Result<Vec<String>> {
        self.backend
            .query_old_data_hours(
                org_id,
                stream_type,
                stream_name,
                time_range,
                include_lone_unindexed,
            )
            .await
    }
    async fn query_deleted(
        &self,
        org_id: &str,
        time_max: i64,
        limit: i64,
    ) -> Result<Vec<FileListDeleted>> {
        self.backend.query_deleted(org_id, time_max, limit).await
    }
    async fn list_deleted(&self) -> Result<Vec<FileListDeleted>> {
        self.backend.list_deleted().await
    }
    async fn get_min_date(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date_range: Option<(String, String)>,
    ) -> Result<String> {
        self.backend
            .get_min_date(org_id, stream_type, stream_name, date_range)
            .await
    }
    async fn get_min_update_at(&self) -> Result<i64> {
        self.backend.get_min_update_at().await
    }
    async fn get_max_update_at(&self) -> Result<i64> {
        self.backend.get_max_update_at().await
    }
    async fn clean_by_min_update_at(&self, val: i64) -> Result<()> {
        if Self::use_mem_cache() {
            self.mem.clean_by_min_update_at(val);
            return Ok(());
        }
        self.backend.clean_by_min_update_at(val).await
    }
    async fn get_updated_streams(&self, time_range: (i64, i64)) -> Result<Vec<String>> {
        self.backend.get_updated_streams(time_range).await
    }
    async fn stats_by_date_range(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date_range: (String, String),
    ) -> Result<StreamStats> {
        self.backend
            .stats_by_date_range(org_id, stream_type, stream_name, date_range)
            .await
    }
    async fn get_stream_stats(
        &self,
        org_id: &str,
        stream_type: Option<StreamType>,
        stream_name: Option<&str>,
    ) -> Result<Vec<(String, StreamStats)>> {
        self.backend
            .get_stream_stats(org_id, stream_type, stream_name)
            .await
    }
    async fn del_stream_stats(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
    ) -> Result<()> {
        self.backend
            .del_stream_stats(org_id, stream_type, stream_name)
            .await
    }
    async fn set_stream_stats(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        stats: &StreamStats,
        is_recent: bool,
    ) -> Result<()> {
        self.backend
            .set_stream_stats(org_id, stream_type, stream_name, stats, is_recent)
            .await
    }
    async fn reset_stream_stats(&self) -> Result<()> {
        self.backend.reset_stream_stats().await
    }
    async fn len(&self) -> usize {
        self.backend.len().await
    }
    async fn is_empty(&self) -> bool {
        self.backend.is_empty().await
    }
    async fn clear(&self) -> Result<()> {
        self.mem.clear();
        self.backend.clear().await
    }
    async fn add_job(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream: &str,
        offset: i64,
    ) -> Result<i64> {
        self.backend.add_job(org_id, stream_type, stream, offset).await
    }
    async fn add_job_for_sweep(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream: &str,
        offset: i64,
    ) -> Result<i64> {
        self.backend
            .add_job_for_sweep(org_id, stream_type, stream, offset)
            .await
    }
    async fn get_pending_jobs(
        &self,
        node: &str,
        limit: i64,
        order: FileListJobOrder,
        min_offsets: Option<i64>,
        max_offsets: Option<i64>,
    ) -> Result<Vec<MergeJobRecord>> {
        self.backend
            .get_pending_jobs(node, limit, order, min_offsets, max_offsets)
            .await
    }
    async fn get_pending_jobs_count(&self) -> Result<stdHashMap<String, stdHashMap<String, i64>>> {
        self.backend.get_pending_jobs_count().await
    }
    async fn reset_jobs_admin(&self, offsets: i64, stream: Option<&str>) -> Result<u64> {
        self.backend.reset_jobs_admin(offsets, stream).await
    }
    async fn touch_job_lease(
        &self,
        id: i64,
        node: &str,
        generation: i64,
        expected_status: FileListJobStatus,
    ) -> Result<bool> {
        self.backend
            .touch_job_lease(id, node, generation, expected_status)
            .await
    }
    async fn set_job_pending_owned(&self, id: i64, node: &str, generation: i64) -> Result<bool> {
        self.backend
            .set_job_pending_owned(id, node, generation)
            .await
    }
    async fn set_job_pending_owned_not_before(
        &self,
        id: i64,
        node: &str,
        generation: i64,
        not_before: i64,
    ) -> Result<bool> {
        self.backend
            .set_job_pending_owned_not_before(id, node, generation, not_before)
            .await
    }
    async fn set_job_done_owned(&self, id: i64, node: &str, generation: i64) -> Result<bool> {
        self.backend.set_job_done_owned(id, node, generation).await
    }
    async fn check_running_jobs(&self, before_date: i64) -> Result<()> {
        self.backend.check_running_jobs(before_date).await
    }
    async fn clean_done_jobs(&self, before_date: i64) -> Result<()> {
        self.backend.clean_done_jobs(before_date).await
    }
    async fn get_pending_dump_jobs(&self, node: &str, limit: i64) -> Result<Vec<DumpJobRecord>> {
        self.backend.get_pending_dump_jobs(node, limit).await
    }
    async fn set_job_dumped_status_owned(
        &self,
        id: i64,
        node: &str,
        generation: i64,
        dumped: bool,
    ) -> Result<bool> {
        self.backend
            .set_job_dumped_status_owned(id, node, generation, dumped)
            .await
    }
    async fn insert_dump_stats(&self, file: &str, stats: &StreamStats) -> Result<()> {
        self.backend.insert_dump_stats(file, stats).await
    }
    async fn delete_dump_stats(&self, file: &str) -> Result<()> {
        self.backend.delete_dump_stats(file).await
    }
    async fn query_dump_stats_by_date_range(
        &self,
        org_id: &str,
        stream_type: StreamType,
        stream_name: &str,
        date_range: (String, String),
    ) -> Result<StreamStats> {
        self.backend
            .query_dump_stats_by_date_range(org_id, stream_type, stream_name, date_range)
            .await
    }
    async fn org_stats_by_account(&self, org_id: &str, account: &str) -> Result<(i64, i64)> {
        self.backend.org_stats_by_account(org_id, account).await
    }
    async fn delete_by_org(&self, org_id: &str) -> Result<()> {
        self.backend.delete_by_org(org_id).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use sqlx::{
        SqlitePool,
        sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    };

    use super::*;

    fn sample_file(id: i64) -> FileKey {
        FileKey::new(
            id,
            "default".to_string(),
            format!(
                "files/default/traces/default/2026/11/30/14/7400000000000000{id:06}.vix"
            ),
            FileMeta {
                min_ts: 1_796_000_000_000_000 + id,
                max_ts: 1_796_000_000_000_000 + id + 1000,
                records: 500_000,
                original_size: 7_500_000_000,
                compressed_size: 218_000_000,
                index_size: 45_000_000,
                index_generation: 1,
                bloom_ver: 1_796_000_000_000_000,
                ..Default::default()
            },
            false,
        )
    }

    #[test]
    fn memory_file_id_cache_crud_invalidation_and_gc() {
        let cache = MemoryFileIdCache::new(DEFAULT_MEM_CACHE_MAX_BYTES);
        let f1 = sample_file(101);
        let f2 = sample_file(102);
        let f3 = sample_file(103);

        cache.batch_add_with_id_at(&[f1.clone(), f2.clone()], 1_000);
        cache.batch_add_with_id_at(std::slice::from_ref(&f3), 5_000);

        let got = cache.query_by_ids(&[101, 102, 999]);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].id, 101);
        assert_eq!(got[1].id, 102);

        // Size update mutates cached FileMeta in place.
        cache.update_compressed_size(&f1.key, 123_456);
        assert_eq!(cache.query_by_ids(&[101])[0].meta.compressed_size, 123_456);
        // Flush moka eviction notifications after replacement: reverse index MUST
        // survive RemovalCause::Replaced so subsequent remove_by_key still works.
        cache.by_id.run_pending_tasks();
        cache.batch_add_with_id_at(std::slice::from_ref(&f3), 5_000);
        cache.by_id.run_pending_tasks();
        assert!(cache.key_to_id.read().contains_key(f1.key.as_str()));
        assert!(cache.key_to_id.read().contains_key(f3.key.as_str()));

        // Key-based invalidation removes both primary and reverse index.
        cache.remove_by_key(&f2.key);
        assert!(cache.query_by_ids(&[102]).is_empty());

        // Min-update-at GC removes only entries older than cutoff.
        cache.clean_by_min_update_at(3_000);
        assert!(cache.query_by_ids(&[101]).is_empty());
        assert_eq!(cache.query_by_ids(&[103]).len(), 1);

        // Removing f3 after duplicate insert (RemovalCause::Replaced) must evict it.
        cache.remove_by_key(&f3.key);
        assert!(cache.query_by_ids(&[103]).is_empty());
    }

    #[test]
    fn memory_file_id_cache_eviction_cleans_reverse_index() {
        // Tiny 4 KiB budget forces evictions when inserting 200 entries.
        let cache = MemoryFileIdCache::new(4 * 1024);
        let files: Vec<FileKey> = (1..=200).map(sample_file).collect();
        cache.batch_add_with_id(&files);
        let live = cache.entry_count();
        assert!(live < 50, "expected bounded eviction, got {live}");
        let rev_len = cache.key_to_id.read().len() as u64;
        assert!(
            rev_len <= live + 2,
            "reverse index leaked entries: rev={rev_len} live={live}"
        );
    }

    #[tokio::test]
    #[ignore = "release benchmark comparing disk SQLite 1000-chunk IN vs MemoryFileIdCache on 20k IDs"]
    async fn bench_file_list_20k_hydration_sqlite_vs_memory() {
        const TOTAL_ROWS: i64 = 50_000;
        const QUERY_IDS: usize = 20_000;
        const CONCURRENCY: usize = 8;
        const ROUNDS: usize = 3;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("bench_metadata.sqlite");
        let opts = SqliteConnectOptions::new()
            .filename(&db_path)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .create_if_missing(true);
        let pool: SqlitePool = SqlitePoolOptions::new()
            .max_connections(32)
            .connect_with(opts)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE file_list (
                id INTEGER PRIMARY KEY,
                account TEXT NOT NULL,
                stream TEXT NOT NULL,
                date TEXT NOT NULL,
                file TEXT NOT NULL,
                min_ts INTEGER NOT NULL,
                max_ts INTEGER NOT NULL,
                records INTEGER NOT NULL,
                original_size INTEGER NOT NULL,
                compressed_size INTEGER NOT NULL,
                index_size INTEGER NOT NULL,
                index_generation INTEGER NOT NULL,
                bloom_ver INTEGER NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let mut tx = pool.begin().await.unwrap();
        let mut all_files = Vec::with_capacity(TOTAL_ROWS as usize);
        for id in 1..=TOTAL_ROWS {
            let f = sample_file(id);
            sqlx::query(
                "INSERT INTO file_list VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
            )
            .bind(f.id)
            .bind(&f.account)
            .bind("default/traces/default")
            .bind("2026/11/30/14")
            .bind(format!("7400000000000000{id:06}.vix"))
            .bind(f.meta.min_ts)
            .bind(f.meta.max_ts)
            .bind(f.meta.records)
            .bind(f.meta.original_size)
            .bind(f.meta.compressed_size)
            .bind(f.meta.index_size)
            .bind(f.meta.index_generation)
            .bind(f.meta.bloom_ver)
            .execute(&mut *tx)
            .await
            .unwrap();
            all_files.push(f);
        }
        tx.commit().await.unwrap();

        let query_ids: Arc<Vec<i64>> = Arc::new((1..=QUERY_IDS as i64).map(|i| i * 2).collect());
        let mem = Arc::new(MemoryFileIdCache::new(DEFAULT_MEM_CACHE_MAX_BYTES));
        mem.batch_add_with_id(&all_files);

        // Single-query timing: SQLite dynamic 1000-chunk IN (exact production implementation).
        let mut sqlite_single = Vec::new();
        let mut mem_single = Vec::new();
        for _ in 0..ROUNDS {
            let t0 = Instant::now();
            let mut got = 0usize;
            for chunk in query_ids.chunks(1000) {
                let ids_str = chunk
                    .iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                let sql = format!(
                    "SELECT id, account, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver FROM file_list WHERE id IN ({ids_str})"
                );
                let rows = sqlx::query_as::<_, FileRecord>(&sql)
                    .fetch_all(&pool)
                    .await
                    .unwrap();
                got += rows.len();
            }
            assert_eq!(got, QUERY_IDS);
            sqlite_single.push(t0.elapsed().as_micros());

            let t1 = Instant::now();
            let rows = mem.query_by_ids(&query_ids);
            assert_eq!(rows.len(), QUERY_IDS);
            mem_single.push(t1.elapsed().as_micros());
        }

        // Concurrent 8-way timing (mirrors 22:15-22:25 forge-server batch on one querier).
        let t_sql_conc = Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..CONCURRENCY {
            let pool = pool.clone();
            let ids = query_ids.clone();
            set.spawn(async move {
                let mut got = 0usize;
                for chunk in ids.chunks(1000) {
                    let ids_str = chunk
                        .iter()
                        .map(|id| id.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    let sql = format!(
                        "SELECT id, account, stream, date, file, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver FROM file_list WHERE id IN ({ids_str})"
                    );
                    let rows = sqlx::query_as::<_, FileRecord>(&sql)
                        .fetch_all(&pool)
                        .await
                        .unwrap();
                    got += rows.len();
                }
                assert_eq!(got, QUERY_IDS);
            });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
        let sqlite_conc_us = t_sql_conc.elapsed().as_micros();

        let t_mem_conc = Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..CONCURRENCY {
            let mem = mem.clone();
            let ids = query_ids.clone();
            set.spawn(async move {
                let rows = mem.query_by_ids(&ids);
                assert_eq!(rows.len(), QUERY_IDS);
            });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
        let mem_conc_us = t_mem_conc.elapsed().as_micros();

        sqlite_single.sort();
        mem_single.sort();
        println!(
            "FILE_LIST_BENCH ids={QUERY_IDS} conc={CONCURRENCY} | sqlite_single_p50_us={} mem_single_p50_us={} speedup_1x={:.1}x | sqlite_conc8_us={} mem_conc8_us={} speedup_8x={:.1}x",
            sqlite_single[ROUNDS / 2],
            mem_single[ROUNDS / 2],
            sqlite_single[ROUNDS / 2] as f64 / mem_single[ROUNDS / 2].max(1) as f64,
            sqlite_conc_us,
            mem_conc_us,
            sqlite_conc_us as f64 / mem_conc_us.max(1) as f64,
        );
    }
}
