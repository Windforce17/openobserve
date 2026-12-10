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

use std::sync::LazyLock as Lazy;

use config::{RwAHashMap, cluster::LOCAL_NODE, meta::stream::StreamType};

use crate::service::db;

static CACHES: Lazy<RwAHashMap<String, (i64, String)>> = Lazy::new(Default::default);
/// Last `(offset, node)` already persisted to `meta` per stream key by this node,
/// so `sync_cache_to_db` avoids re-writing unchanged offsets every cycle.
static SYNCED_CACHES: Lazy<RwAHashMap<String, (i64, String)>> = Lazy::new(Default::default);
/// Serializes DB-mutating offset transitions (`sync_cache_to_db`, lease release,
/// `del_offset`, `reset_offset`) so an in-flight sync cannot overwrite a newer
/// release/delete/reset or leave a ghost entry in `SYNCED_CACHES`.
/// Lock acquisition order: `SYNC_LOCK` -> `CACHES` -> `SYNCED_CACHES`.
static SYNC_LOCK: Lazy<tokio::sync::Mutex<()>> = Lazy::new(|| tokio::sync::Mutex::new(()));

fn mk_key(org_id: &str, stream_type: StreamType, stream_name: &str) -> String {
    format!("/compact/files/{org_id}/{stream_type}/{stream_name}")
}

pub async fn get_offset_from_cache(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
) -> Option<(i64, String)> {
    let key = mk_key(org_id, stream_type, stream_name);
    let r = CACHES.read().await;
    r.get(&key).cloned()
}

pub async fn get_offset(org_id: &str, stream_type: StreamType, stream_name: &str) -> (i64, String) {
    let key = mk_key(org_id, stream_type, stream_name);
    let r = CACHES.read().await;
    if let Some(val) = r.get(&key) {
        return val.clone();
    }
    drop(r);

    let mut value = match db::get(&key).await {
        Ok(ret) => String::from_utf8_lossy(&ret).to_string(),
        Err(_) => String::from("0"),
    };
    if value.is_empty() {
        value = String::from("0");
    }
    let (offset, node) = if value.contains(';') {
        let mut parts = value.split(';');
        let offset: i64 = parts.next().unwrap().parse().unwrap();
        let node = parts.next().unwrap().to_string();
        (offset, node)
    } else {
        (value.parse().unwrap(), String::from(""))
    };
    // only cache the value if it's empty or it's from this node
    if node.is_empty() || LOCAL_NODE.uuid.eq(&node) {
        let mut w = CACHES.write().await;
        let mut sw = SYNCED_CACHES.write().await;
        if !w.contains_key(&key) {
            w.insert(key.clone(), (offset, node.clone()));
            sw.insert(key, (offset, node.clone()));
        }
        drop(sw);
        drop(w);
    }
    (offset, node)
}

pub async fn set_offset(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    offset: i64,
    node: Option<&str>,
) -> Result<(), anyhow::Error> {
    let key = mk_key(org_id, stream_type, stream_name);
    let Some(node) = node else {
        // release this key from this node
        let _sync_guard = SYNC_LOCK.lock().await;
        db::put(&key, offset.to_string().into(), db::NO_NEED_WATCH, None).await?;
        let mut w = CACHES.write().await;
        let mut sw = SYNCED_CACHES.write().await;
        w.remove(&key);
        sw.remove(&key);
        drop(sw);
        drop(w);
        return Ok(());
    };

    // set this key to this node
    let mut w = CACHES.write().await;
    w.insert(key, (offset, node.to_string()));
    drop(w);
    Ok(())
}

pub async fn del_offset(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
) -> Result<(), anyhow::Error> {
    let key = mk_key(org_id, stream_type, stream_name);
    let _sync_guard = SYNC_LOCK.lock().await;
    let mut w = CACHES.write().await;
    let mut sw = SYNCED_CACHES.write().await;
    w.remove(&key);
    sw.remove(&key);
    drop(sw);
    drop(w);
    db::delete_if_exists(&key, false, db::NO_NEED_WATCH)
        .await
        .map_err(Into::into)
}

pub async fn reset_offset(time: i64, stream: Option<&str>) -> Result<u64, anyhow::Error> {
    let _sync_guard = SYNC_LOCK.lock().await;
    let prefix = match stream {
        Some(s) => format!("/compact/files/{s}"),
        None => "/compact/files/".to_string(),
    };
    let ret = db::list(&prefix).await?;
    let count = ret.len() as u64;
    for key in ret.keys() {
        db::put(key, time.to_string().into(), db::NO_NEED_WATCH, None).await?;
    }
    let mut w = CACHES.write().await;
    let mut sw = SYNCED_CACHES.write().await;
    w.clear();
    sw.clear();
    drop(sw);
    drop(w);
    Ok(count)
}

pub async fn list_offset() -> Result<Vec<(String, i64)>, anyhow::Error> {
    let mut items = Vec::new();
    let key = "/compact/files/";
    let ret = db::list(key).await?;
    for (item_key, item_value) in ret {
        let item_key = item_key.strip_prefix(key).unwrap();
        let value = String::from_utf8_lossy(&item_value).to_string();
        let offset = if value.contains(';') {
            let mut parts = value.split(';');
            parts.next().unwrap().parse().unwrap()
        } else {
            value.parse().unwrap()
        };
        items.push((item_key.to_string(), offset));
    }
    Ok(items)
}

pub async fn sync_cache_to_db() -> Result<(), anyhow::Error> {
    let _sync_guard = SYNC_LOCK.lock().await;
    // Snapshot dirty entries without holding locks across DB I/O.
    let dirty: Vec<(String, i64, String)> = {
        let r = CACHES.read().await;
        let synced = SYNCED_CACHES.read().await;
        r.iter()
            .filter_map(|(key, (offset, node))| {
                if *offset <= 0 {
                    return None;
                }
                if synced.get(key) == Some(&(*offset, node.clone())) {
                    return None;
                }
                Some((key.clone(), *offset, node.clone()))
            })
            .collect()
    };
    for (key, offset, node) in dirty {
        let val = if !node.is_empty() {
            format!("{offset};{node}")
        } else {
            offset.to_string()
        };
        db::put(&key, val.into(), db::NO_NEED_WATCH, None).await?;
        let r = CACHES.read().await;
        let mut sw = SYNCED_CACHES.write().await;
        if r.contains_key(&key) {
            sw.insert(key, (offset, node));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mk_key_format() {
        let key = mk_key("myorg", StreamType::Logs, "app_logs");
        assert_eq!(key, "/compact/files/myorg/logs/app_logs");
    }

    #[test]
    fn test_mk_key_metrics_stream() {
        let key = mk_key("org1", StreamType::Metrics, "cpu_usage");
        assert_eq!(key, "/compact/files/org1/metrics/cpu_usage");
    }

    #[tokio::test]
    async fn test_compact_files() {
        // self-sufficient db setup — see compact::retention::test_delete_all
        // (schedule-sensitive "no such table: meta" flake otherwise, M20b)
        infra::db::create_table().await.unwrap();
        const OFFSET: i64 = 100;
        set_offset(
            "default",
            "logs".into(),
            "compact_file",
            OFFSET,
            Some("LOCAL"),
        )
        .await
        .unwrap();
        sync_cache_to_db().await.unwrap();
        assert_eq!(
            get_offset("default", "logs".into(), "compact_file").await,
            (OFFSET, "LOCAL".to_string())
        );
        assert!(!list_offset().await.unwrap().is_empty());
        // Re-syncing unchanged value is a no-op and del_offset clears SYNCED_CACHES
        // so re-inserting the same offset persists cleanly again.
        sync_cache_to_db().await.unwrap();
        del_offset("default", "logs".into(), "compact_file")
            .await
            .unwrap();
        let key = mk_key("default", StreamType::Logs, "compact_file");
        assert!(!SYNCED_CACHES.read().await.contains_key(&key));
        set_offset(
            "default",
            "logs".into(),
            "compact_file",
            OFFSET,
            Some("LOCAL"),
        )
        .await
        .unwrap();
        sync_cache_to_db().await.unwrap();
        let raw = db::get(&key).await.unwrap();
        assert_eq!(String::from_utf8_lossy(&raw), format!("{OFFSET};LOCAL"));
        del_offset("default", "logs".into(), "compact_file")
            .await
            .unwrap();
    }
}
