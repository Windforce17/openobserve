//! Reproducible PostgreSQL 17 integration correctness, concurrency, generic-plan,
//! and performance verification for `db::postgres`, `wal_segments`, and
//! `file_list::postgres`.
//!
//! Run against a local PostgreSQL 17 instance with `pg_stat_statements` enabled:
//! ```bash
//! ZO_META_STORE=postgres ZO_LOCAL_MODE=false \
//!   ZO_META_POSTGRES_DSN="postgresql://postgres:password@127.0.0.1:15432/openobserve_test" \
//!   cargo test -p infra --test pg_perf_verify -- --ignored --nocapture --test-threads=1
//! ```

use std::time::Instant;

use bytes::Bytes;
use config::meta::stream::{FileKey, FileListBookKeepMode, FileListDeleted, FileMeta, StreamType};
use infra::{
    db::{
        self,
        postgres::{CLIENT, CLIENT_DDL, CLIENT_RO, has_dedicated_ddl_pool, has_dedicated_ro_pool},
    },
    errors::Error,
    file_list, wal_segments,
};
use sqlx::Row;

async fn reset_stats_and_db() {
    let pool = CLIENT.clone();
    for stmt in [
        "DROP TABLE IF EXISTS wal_segments CASCADE",
        "DROP TABLE IF EXISTS file_list CASCADE",
        "DROP TABLE IF EXISTS file_list_history CASCADE",
        "DROP TABLE IF EXISTS file_list_deleted CASCADE",
        "DROP TABLE IF EXISTS file_list_jobs CASCADE",
        "DROP TABLE IF EXISTS stream_stats CASCADE",
        "DROP TABLE IF EXISTS meta CASCADE",
    ] {
        sqlx::query(stmt).execute(&pool).await.unwrap();
    }
    db::create_table().await.unwrap();
    file_list::create_table().await.unwrap();
    file_list::create_table_index().await.unwrap();
    wal_segments::create_table().await.unwrap();
    let _ = sqlx::query("SELECT pg_stat_statements_reset()")
        .execute(&pool)
        .await;
}

async fn db_counters() -> (i64, i64, i64) {
    let pool = CLIENT.clone();
    let _ = sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(&pool)
        .await;
    // Give the stats flush a moment to become visible in pg_stat_database.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let row = sqlx::query(
        "SELECT xact_commit, xact_rollback, blks_hit FROM pg_stat_database WHERE datname = current_database()",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    (
        row.get::<i64, _>("xact_commit"),
        row.get::<i64, _>("xact_rollback"),
        row.get::<i64, _>("blks_hit"),
    )
}

async fn pgss_distinct_count() -> i64 {
    let pool = CLIENT.clone();
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())",
    )
    .fetch_one(&pool)
    .await
    .unwrap()
}

fn explain_plan_lines(rows: Vec<sqlx::postgres::PgRow>) -> String {
    rows.into_iter()
        .map(|r| r.get::<String, _>(0))
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
#[ignore = "Requires local PostgreSQL 17 with pg_stat_statements"]
async fn pg_benchmark_and_verify() {
    reset_stats_and_db().await;
    let pool = CLIENT.clone();

    // =========================================================================
    // 1. Verify pool consolidation, safe shutdown_ddl_pool, and application_name
    // =========================================================================
    assert!(!has_dedicated_ro_pool());
    assert!(!has_dedicated_ddl_pool());
    // Touch CLIENT_RO and CLIENT_DDL, then call shutdown_ddl_pool(); CLIENT must stay open!
    let _ro_check: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&*CLIENT_RO)
        .await
        .unwrap();
    let _ddl_check: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&*CLIENT_DDL)
        .await
        .unwrap();
    db::postgres::shutdown_ddl_pool().await.unwrap();
    assert!(
        !CLIENT.is_closed(),
        "shutdown_ddl_pool must NOT close CLIENT when sharing the same DSN"
    );
    let _still_alive: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    let conns: Vec<(Option<String>, i64)> = sqlx::query_as(
        "SELECT application_name, count(*) FROM pg_stat_activity WHERE datname = current_database() GROUP BY 1 ORDER BY 2 DESC",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    println!("[CONNECTIONS] {conns:?}");
    assert!(
        conns
            .iter()
            .any(|(name, _)| name.as_deref().unwrap_or("").starts_with("obs-")),
        "expected obs-* application_name in pg_stat_activity, got {conns:?}"
    );

    // Verify wal_segments partial covering index and table tuning
    let idx_valid: Option<bool> = sqlx::query_scalar(
        "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('wal_segments_unbuilt_id_idx')",
    )
    .fetch_optional(&pool)
    .await
    .unwrap();
    assert_eq!(
        idx_valid,
        Some(true),
        "wal_segments_unbuilt_id_idx must exist and be valid"
    );
    let reloptions: Option<String> = sqlx::query_scalar(
        "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE relname = 'wal_segments'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let reloptions = reloptions.unwrap_or_default();
    assert!(
        reloptions.contains("fillfactor=80")
            && reloptions.contains("autovacuum_vacuum_scale_factor=0.01"),
        "expected wal_segments reloptions tuning, got: {reloptions}"
    );

    // =========================================================================
    // 2. Seed realistic production-shaped corpus
    //    - 50,000 wal_segments (49,200 Built + 800 Pending/Building, 1.5KB JSON)
    //    - 30 daily partitions of file_list (30,000 rows)
    // =========================================================================
    let streams_json: String = serde_json::to_string(
        &(0..30)
            .map(|i| format!("default/logs/k8s_prod_stream_{i:02}"))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let ranges_json: String = format!(
        "[{}]",
        (0..30)
            .map(|i| format!("[{},{}]", i, i + 10))
            .collect::<Vec<_>>()
            .join(",")
    );
    let base_ts: i64 = 1_765_000_000_000_000;
    sqlx::query(
        r#"
        INSERT INTO wal_segments
            (node_uuid, seq, object_key, min_ts, max_ts, size, streams, stream_ranges, status, builder_node, created_at, updated_at)
        SELECT
            'node-' || (g % 5),
            g,
            'wal_segments/node-' || (g % 5) || '/' || g || '.seg',
            $1 + g * 1000,
            $1 + g * 1000 + 500000,
            2097152,
            $2,
            $3,
            CASE WHEN g <= 49200 THEN 2 ELSE (g % 2)::smallint END,
            CASE WHEN g > 49200 AND (g % 2) = 1 THEN 'builder-1' ELSE '' END,
            $1 + g * 1000,
            $1 + g * 1000
        FROM generate_series(1, 50000) AS g;
        "#,
    )
    .bind(base_ts)
    .bind(&streams_json)
    .bind(&ranges_json)
    .execute(&pool)
    .await
    .unwrap();
    // VACUUM ANALYZE populates the visibility map so PostgreSQL can do Index Only Scan
    sqlx::query("VACUUM ANALYZE wal_segments")
        .execute(&pool)
        .await
        .unwrap();

    for day in 1..=30 {
        let d = format!("2026/11/{day:02}");
        let next_d = if day < 30 {
            format!("2026/11/{:02}", day + 1)
        } else {
            "2026/12/01".to_string()
        };
        let pname = format!("file_list_p_202611{day:02}");
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {pname} PARTITION OF file_list FOR VALUES FROM ('{d}/00') TO ('{next_d}/00')"
        ))
        .execute(&pool)
        .await
        .unwrap();
    }
    sqlx::query(
        r#"
        INSERT INTO file_list
            (account, org, stream, date, file, deleted, min_ts, max_ts, records, original_size, compressed_size, index_size, index_generation, bloom_ver, flattened, updated_at)
        SELECT
            'default',
            'default',
            'default/logs/stream_' || (g % 10),
            '2026/11/' || lpad((((g - 1) % 30) + 1)::text, 2, '0') || '/' || lpad(((g % 24))::text, 2, '0'),
            'file_' || g || '.vix',
            false,
            $1 + g * 1000,
            $1 + g * 1000 + 500000,
            1000,
            1048576,
            262144,
            65536,
            0,
            CASE WHEN g % 50 = 0 THEN 0 ELSE 1000 END,
            false,
            $1 + g * 1000
        FROM generate_series(1, 30000) AS g;
        "#,
    )
    .bind(base_ts)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE file_list")
        .execute(&pool)
        .await
        .unwrap();

    // =========================================================================
    // 3. Correctness & Concurrency Verification on PG 17
    // =========================================================================

    // 3a. wal_segments::list_unbuilt_prefetch_after matches list_unbuilt_after
    let full = wal_segments::list_unbuilt_after(49744, 1000).await.unwrap();
    let lite = wal_segments::list_unbuilt_prefetch_after(49744, 1000)
        .await
        .unwrap();
    assert_eq!(lite.len(), full.len());
    for (l, f) in lite.iter().zip(&full) {
        assert_eq!(l.id, f.id);
        assert_eq!(l.object_key, f.object_key);
        assert_eq!(l.size, f.size);
    }

    // 3b. PostgresDb::put correctness: insert, update, unchanged skips heap update, concurrent
    // upserts
    let db_client = db::get_db().await;
    db_client
        .put(
            "/compact/files/default/logs/put_test",
            Bytes::from("v1"),
            false,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        db_client
            .get("/compact/files/default/logs/put_test")
            .await
            .unwrap(),
        Bytes::from("v1")
    );
    let _ = sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(&pool)
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let upd_before: i64 =
        sqlx::query_scalar("SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname = 'meta'")
            .fetch_one(&pool)
            .await
            .unwrap();
    for _ in 0..20 {
        db_client
            .put(
                "/compact/files/default/logs/put_test",
                Bytes::from("v1"),
                false,
                None,
            )
            .await
            .unwrap();
    }
    let _ = sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(&pool)
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let upd_after_noop: i64 =
        sqlx::query_scalar("SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname = 'meta'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        upd_before, upd_after_noop,
        "unchanged meta value must skip heap updates via IS DISTINCT FROM"
    );
    // Concurrent writers on the same key must all succeed with zero deadlocks
    let mut handles = Vec::new();
    for i in 0..16 {
        handles.push(tokio::spawn(async move {
            let db = db::get_db().await;
            db.put(
                "/compact/files/default/logs/put_race",
                Bytes::from(format!("val-{i}")),
                false,
                None,
            )
            .await
            .unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let final_val = db_client
        .get("/compact/files/default/logs/put_race")
        .await
        .unwrap();
    assert!(std::str::from_utf8(&final_val).unwrap().starts_with("val-"));

    // 3c. file_list: query_ids_by_files (with special char / single quote), retire_files (id>0,
    // id<=0, conflict),     update_dump_records, batch_add_deleted + batch_remove_deleted (id>0
    // and id<=0)
    let special_key = "files/default/logs/q_stream/2026/11/15/12/a'b_test.vix";
    let fk1 = FileKey::new(
        0,
        "default".into(),
        special_key.into(),
        FileMeta {
            min_ts: base_ts,
            max_ts: base_ts + 100,
            records: 10,
            original_size: 100,
            compressed_size: 50,
            index_size: 20,
            index_generation: 0,
            bloom_ver: 0,
            flattened: false,
        },
        false,
    );
    file_list::batch_add(std::slice::from_ref(&fk1))
        .await
        .unwrap();
    let id_map = file_list::query_ids_by_files(std::slice::from_ref(&fk1))
        .await
        .unwrap();
    let fk1_id = *id_map
        .get(special_key)
        .expect("special quote filename must resolve");
    assert!(fk1_id > 0);
    // Generation mismatch must fail & roll back retire_files
    let mut stale_fk1 = fk1.clone();
    stale_fk1.id = fk1_id;
    stale_fk1.meta.index_generation = 999;
    let err = file_list::retire_files(
        &[stale_fk1],
        FileListBookKeepMode::Deleted,
        base_ts - 10_000,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::FileGenerationConflict(_)));
    assert!(file_list::contains(special_key).await.unwrap());
    // Exact match retires and inserts into file_list_deleted
    let mut exact_fk1 = fk1.clone();
    exact_fk1.id = fk1_id;
    file_list::retire_files(
        &[exact_fk1],
        FileListBookKeepMode::Deleted,
        base_ts - 10_000,
    )
    .await
    .unwrap();
    assert!(!file_list::contains(special_key).await.unwrap());

    // 3d. query_deleted: staged sidecar atomic disarm + mutual exclusion against
    // publish_index_generation
    //     + concurrent FOR UPDATE SKIP LOCKED partitioning + invalid staged sidecar error
    let sidecar_target_key = "files/default/logs/sc_stream/2026/11/15/13/sc_file.vix";
    let sc_fk = FileKey::new(
        0,
        "default".into(),
        sidecar_target_key.into(),
        FileMeta {
            min_ts: base_ts,
            max_ts: base_ts + 100,
            records: 10,
            original_size: 100,
            compressed_size: 50,
            index_size: 0,
            index_generation: 0,
            bloom_ver: 0,
            flattened: false,
        },
        false,
    );
    file_list::batch_add(std::slice::from_ref(&sc_fk))
        .await
        .unwrap();
    let staged_gen = file_list::stage_index_generation(&sc_fk, base_ts - 50_000)
        .await
        .unwrap();
    assert!(staged_gen > 0);
    // Key-based batch_remove_deleted (id=0) must NOT wipe an armed staged sidecar ticket.
    file_list::batch_remove_deleted(&[FileKey::new(
        0,
        "default".into(),
        sidecar_target_key.into(),
        FileMeta::default(),
        false,
    )])
    .await
    .unwrap();
    let armed_still_there: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM file_list_deleted WHERE id = $1 AND index_file AND index_generation = $1",
    )
    .bind(staged_gen)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        armed_still_there, 1,
        "key-based batch_remove_deleted must leave armed staged sidecar tickets intact"
    );
    // query_deleted claims and atomically converts the staged ticket into exact `.vxi`
    let claimed = file_list::query_deleted("default", base_ts, 100)
        .await
        .unwrap();
    let expected_vxi = config::vix_sidecar_key(sidecar_target_key, staged_gen).unwrap();
    let sc_row = claimed
        .iter()
        .find(|r| r.id == staged_gen)
        .expect("staged ticket must be claimed");
    assert_eq!(sc_row.file, expected_vxi);
    assert!(!sc_row.index_file);
    assert_eq!(sc_row.index_generation, 0);
    // Late publish_index_generation MUST fail cleanly (returns Ok(false)) after disarm!
    let published = file_list::publish_index_generation(&sc_fk, 1234, staged_gen, base_ts)
        .await
        .unwrap();
    assert!(
        !published,
        "publish_index_generation must return false after query_deleted disarmed the ticket"
    );
    // Clean up claimed rows via batch_remove_deleted (testing both id>0 and id<=0 paths)
    let mut del_by_id = Vec::new();
    let mut del_by_key = Vec::new();
    for (idx, item) in claimed.iter().enumerate() {
        if idx % 2 == 0 {
            del_by_id.push(FileKey::new(
                item.id,
                item.account.clone(),
                item.file.clone(),
                FileMeta::default(),
                false,
            ));
        } else {
            del_by_key.push(FileKey::new(
                0,
                item.account.clone(),
                item.file.clone(),
                FileMeta::default(),
                false,
            ));
        }
    }
    file_list::batch_remove_deleted(&del_by_id).await.unwrap();
    file_list::batch_remove_deleted(&del_by_key).await.unwrap();
    assert!(file_list::list_deleted().await.unwrap().is_empty());

    // Concurrent query_deleted SKIP LOCKED partitioning test
    let mut bulk_del = Vec::new();
    for i in 0..40 {
        bulk_del.push(FileListDeleted {
            id: 0,
            account: "default".into(),
            file: format!("files/default/logs/conc_del/2026/11/15/14/cd_{i}.vix"),
            index_generation: 0,
            index_file: false,
            flattened: false,
        });
    }
    file_list::batch_add_deleted("default", base_ts - 60_000, &bulk_del)
        .await
        .unwrap();
    let mut c_handles = Vec::new();
    for _ in 0..4 {
        c_handles.push(tokio::spawn(async move {
            file_list::query_deleted("default", base_ts, 10)
                .await
                .unwrap()
        }));
    }
    let mut seen_ids = std::collections::HashSet::new();
    for h in c_handles {
        for item in h.await.unwrap() {
            assert!(
                seen_ids.insert(item.id),
                "concurrent query_deleted claimed duplicate id {}",
                item.id
            );
        }
    }
    assert_eq!(seen_ids.len(), 40);
    sqlx::query("DELETE FROM file_list_deleted")
        .execute(&pool)
        .await
        .unwrap();

    // 3e. query_deleted atomic rollback on invalid staged sidecar:
    //     a poison staged sidecar in the same batch must return InvalidFileMeta AND leave
    //     sibling valid rows (and sibling valid staged sidecars) completely untouched!
    let good_ts = base_ts - 70_000;
    let good_sc_gen = file_list::stage_index_generation(&sc_fk, good_ts)
        .await
        .unwrap();
    file_list::batch_add_deleted(
        "default",
        good_ts + 1,
        &[
            FileListDeleted {
                id: 0,
                account: "default".into(),
                file: "files/default/logs/poison_check/2026/11/15/14/good_sibling.vix".into(),
                index_generation: 0,
                index_file: false,
                flattened: false,
            },
            FileListDeleted {
                id: 0,
                account: "default".into(),
                file: "files/default/logs/poison_check/2026/11/15/14/bad_sidecar.parquet".into(),
                index_generation: 42,
                index_file: true,
                flattened: false,
            },
        ],
    )
    .await
    .unwrap();
    let poison_err = file_list::query_deleted("default", base_ts, 100)
        .await
        .unwrap_err();
    assert!(
        matches!(poison_err, Error::InvalidFileMeta(_)),
        "expected InvalidFileMeta on poison staged sidecar, got {poison_err:?}"
    );
    // Verify the valid staged sidecar was NOT disarmed and sibling row created_at was NOT bumped
    let (sc_index_file, sc_gen_after, sc_created_after): (bool, i64, i64) = sqlx::query_as(
        "SELECT index_file, index_generation, created_at FROM file_list_deleted WHERE id = $1",
    )
    .bind(good_sc_gen)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        sc_index_file,
        "valid staged sidecar must stay armed after atomic rollback"
    );
    assert_eq!(sc_gen_after, good_sc_gen);
    assert_eq!(sc_created_after, good_ts);
    let sibling_created: i64 = sqlx::query_scalar(
        "SELECT created_at FROM file_list_deleted WHERE file = 'good_sibling.vix'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        sibling_created,
        good_ts + 1,
        "sibling valid row must not have created_at bumped when batch aborts on poison row"
    );
    sqlx::query("DELETE FROM file_list_deleted")
        .execute(&pool)
        .await
        .unwrap();

    // 3f. query_deleted preserves created_at ASC ordering even when an older id has a newer
    // created_at
    file_list::batch_add_deleted(
        "default",
        base_ts - 20_000,
        &[FileListDeleted {
            id: 0,
            account: "default".into(),
            file: "files/default/logs/ord_del/2026/11/15/14/older_id_newer_ts.vix".into(),
            index_generation: 0,
            index_file: false,
            flattened: false,
        }],
    )
    .await
    .unwrap();
    file_list::batch_add_deleted(
        "default",
        base_ts - 40_000,
        &[FileListDeleted {
            id: 0,
            account: "default".into(),
            file: "files/default/logs/ord_del/2026/11/15/14/newer_id_older_ts.vix".into(),
            index_generation: 0,
            index_file: false,
            flattened: false,
        }],
    )
    .await
    .unwrap();
    let ordered = file_list::query_deleted("default", base_ts, 10)
        .await
        .unwrap();
    assert_eq!(ordered.len(), 2);
    assert!(
        ordered[0].file.ends_with("newer_id_older_ts.vix")
            && ordered[1].file.ends_with("older_id_newer_ts.vix"),
        "query_deleted must return rows in old created_at ASC order, got: {:?}",
        ordered.iter().map(|r| &r.file).collect::<Vec<_>>()
    );
    sqlx::query("DELETE FROM file_list_deleted")
        .execute(&pool)
        .await
        .unwrap();

    // 3g. update_dump_records rejects duplicate (date, id) up front without writing dump_file
    let dump_src_key = "files/default/logs/dump_dup/2026/11/15/15/src_0.vix";
    let dump_src_fk = FileKey::new(
        0,
        "default".into(),
        dump_src_key.into(),
        FileMeta {
            min_ts: base_ts,
            max_ts: base_ts + 100,
            records: 5,
            original_size: 50,
            compressed_size: 25,
            index_size: 10,
            index_generation: 0,
            bloom_ver: 0,
            flattened: false,
        },
        false,
    );
    file_list::batch_add(std::slice::from_ref(&dump_src_fk))
        .await
        .unwrap();
    let dump_src_id = *file_list::query_ids_by_files(std::slice::from_ref(&dump_src_fk))
        .await
        .unwrap()
        .get(dump_src_key)
        .unwrap();
    let dump_out_key = "files/default/logs/dump_dup/2026/11/15/15/dumped_out.vix";
    let dump_out_fk = FileKey::new(
        0,
        "default".into(),
        dump_out_key.into(),
        dump_src_fk.meta,
        false,
    );
    let dup_err = file_list::update_dump_records(
        &dump_out_fk,
        &[
            (dump_src_id, 0, 10, "2026/11/15/15".into()),
            (dump_src_id, 0, 10, "2026/11/15/15".into()),
        ],
    )
    .await
    .unwrap_err();
    assert!(
        matches!(dup_err, Error::FileGenerationConflict(_)),
        "duplicate expected rows in update_dump_records must fail with FileGenerationConflict, got {dup_err:?}"
    );
    assert!(
        !file_list::contains(dump_out_key).await.unwrap(),
        "dump output must not be inserted when duplicate source rows are rejected"
    );

    // 3h. wal_segments::create_table() advisory-lock guard: while another session holds the
    //     build lock and the index appears indisvalid=false, a concurrent boot must NOT drop it.
    {
        let mut lock_conn = pool.acquire().await.unwrap();
        let got_lock: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock(hashtext('obs:wal_segments_unbuilt_id_idx'))",
        )
        .fetch_one(&mut *lock_conn)
        .await
        .unwrap();
        assert!(got_lock);
        sqlx::query(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'wal_segments_unbuilt_id_idx'::regclass",
        )
        .execute(&mut *lock_conn)
        .await
        .unwrap();
        // Concurrent boot sees indisvalid=false, fails pg_try_advisory_lock, and MUST NOT drop it!
        wal_segments::create_table().await.unwrap();
        let still_exists: Option<bool> = sqlx::query_scalar(
            "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('wal_segments_unbuilt_id_idx')",
        )
        .fetch_optional(&mut *lock_conn)
        .await
        .unwrap();
        assert_eq!(
            still_exists,
            Some(false),
            "concurrent boot must NOT drop an index while another pod holds the build advisory lock"
        );
        sqlx::query("SELECT pg_advisory_unlock(hashtext('obs:wal_segments_unbuilt_id_idx'))")
            .execute(&mut *lock_conn)
            .await
            .unwrap();
        drop(lock_conn);
        // Once the lock is released (no active CREATE INDEX in progress), boot repairs the stale
        // invalid index!
        wal_segments::create_table().await.unwrap();
        let repaired: Option<bool> = sqlx::query_scalar(
            "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('wal_segments_unbuilt_id_idx')",
        )
        .fetch_optional(&pool)
        .await
        .unwrap();
        assert_eq!(
            repaired,
            Some(true),
            "stale invalid index with no active build must be repaired to valid"
        );
    }

    // =========================================================================
    // 4. Performance Benchmarks (exact same workload as baseline)
    // =========================================================================
    let _ = sqlx::query("SELECT pg_stat_statements_reset()")
        .execute(&pool)
        .await;

    // BENCH A: wal_segments::list_unbuilt_prefetch_after x200 (vs baseline list_unbuilt_after)
    let t = Instant::now();
    let mut prefetch_rows = 0usize;
    for _ in 0..200 {
        let rows = wal_segments::list_unbuilt_prefetch_after(49744, 1000)
            .await
            .unwrap();
        prefetch_rows += rows.len();
    }
    let bench_a_ms = t.elapsed().as_secs_f64() * 1000.0;
    println!(
        "[BENCH A] wal_segments::list_unbuilt_prefetch_after x200: {:.2} ms ({:.3} ms/call, total rows={})",
        bench_a_ms,
        bench_a_ms / 200.0,
        prefetch_rows
    );

    // BENCH B: wal_segments heartbeat + set_l0_planned + get_by_ids across 60 lengths
    let building_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM wal_segments WHERE status = 1 AND builder_node = 'builder-1' ORDER BY id LIMIT 100",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let pgss_before_b = pgss_distinct_count().await;
    let t = Instant::now();
    for len in 1..=60 {
        let slice = &building_ids[..len];
        wal_segments::heartbeat(slice, "builder-1").await.unwrap();
        wal_segments::set_l0_planned(slice, "builder-1", &["files/a.vix".to_string()])
            .await
            .unwrap();
        let got = wal_segments::get_by_ids(slice).await.unwrap();
        assert_eq!(got.len(), len);
    }
    let bench_b_ms = t.elapsed().as_secs_f64() * 1000.0;
    let pgss_after_b = pgss_distinct_count().await;
    println!(
        "[BENCH B] wal_segments heartbeat+l0_planned+get_by_ids (60 lengths): {:.2} ms, new pgss entries={}",
        bench_b_ms,
        pgss_after_b - pgss_before_b
    );
    assert!(
        pgss_after_b - pgss_before_b <= 5,
        "expected <= 5 pgss entries (3 static queries), got {}",
        pgss_after_b - pgss_before_b
    );

    // BENCH C: db::put x200 (100 unchanged + 100 changed)
    db_client
        .put(
            "/compact/files/default/logs/stream_0",
            Bytes::from("100;node-1"),
            false,
            None,
        )
        .await
        .unwrap();
    let (c1, r1, _) = db_counters().await;
    let t = Instant::now();
    for i in 0..200 {
        let val = if i % 2 == 0 {
            "100;node-1".to_string()
        } else {
            format!("{};node-1", 100 + i)
        };
        db_client
            .put(
                "/compact/files/default/logs/stream_0",
                Bytes::from(val),
                false,
                None,
            )
            .await
            .unwrap();
    }
    let bench_c_ms = t.elapsed().as_secs_f64() * 1000.0;
    let (c2, r2, _) = db_counters().await;
    println!(
        "[BENCH C] db::put x200: {:.2} ms ({:.3} ms/call), delta commits={}, rollbacks={}",
        bench_c_ms,
        bench_c_ms / 200.0,
        c2 - c1,
        r2 - r1
    );

    // BENCH D: query_deleted (empty) x200 -> MUST have 0 rollbacks!
    let (c1, r1, _) = db_counters().await;
    let t = Instant::now();
    for _ in 0..200 {
        let got = file_list::query_deleted("default", base_ts + 999_999_999, 1000)
            .await
            .unwrap();
        assert!(got.is_empty());
    }
    let bench_d_ms = t.elapsed().as_secs_f64() * 1000.0;
    let (c2, r2, _) = db_counters().await;
    println!(
        "[BENCH D] query_deleted (empty) x200: {:.2} ms ({:.3} ms/call), delta commits={}, rollbacks={}",
        bench_d_ms,
        bench_d_ms / 200.0,
        c2 - c1,
        r2 - r1
    );
    assert_eq!(r2 - r1, 0, "empty query_deleted must cause ZERO rollbacks");

    // BENCH E: file_list batch_add(50) + update_bloom_ver_from(50) + batch_process_del(50)
    let pgss_before_e = pgss_distinct_count().await;
    let mut keys = Vec::new();
    for i in 0..50 {
        keys.push(FileKey::new(
            0,
            "default".to_string(),
            format!("files/default/logs/bench_stream/2026/11/15/10/bfile_{i}.vix"),
            FileMeta {
                min_ts: base_ts + i * 100,
                max_ts: base_ts + i * 100 + 50,
                records: 100,
                original_size: 10000,
                compressed_size: 2000,
                index_size: 1000,
                index_generation: 0,
                bloom_ver: 0,
                flattened: false,
            },
            false,
        ));
    }
    let t = Instant::now();
    file_list::batch_add(&keys).await.unwrap();
    let inserted =
        file_list::query_for_bloom("default", StreamType::Logs, "bench_stream", "2026/11/15/10")
            .await
            .unwrap();
    assert_eq!(inserted.len(), 50);
    let expected_bloom: Vec<(i64, i64, i64)> = inserted
        .iter()
        .map(|r| (r.id, r.index_generation, r.index_size))
        .collect();
    let updated_bloom = file_list::update_bloom_ver_from(
        "default",
        StreamType::Logs,
        "bench_stream",
        "2026/11/15/10",
        &expected_bloom,
        0,
        123456,
    )
    .await
    .unwrap();
    assert_eq!(updated_bloom, 50);
    let del_keys: Vec<FileKey> = inserted
        .iter()
        .map(|r| {
            let mut k = FileKey::from(r);
            k.deleted = true;
            k
        })
        .collect();
    file_list::batch_process(&del_keys).await.unwrap();
    let bench_e_ms = t.elapsed().as_secs_f64() * 1000.0;
    let pgss_after_e = pgss_distinct_count().await;
    println!(
        "[BENCH E] file_list batch_add(50)+bloom_from(50)+batch_process_del(50): {:.2} ms, new pgss entries={}",
        bench_e_ms,
        pgss_after_e - pgss_before_e
    );

    // BENCH F: file_list_jobs add_job x200 (100 new + 100 existing pending)
    let (c1, r1, _) = db_counters().await;
    let t = Instant::now();
    for i in 0..100 {
        let id1 = file_list::add_job(
            "default",
            StreamType::Logs,
            "stream_0",
            base_ts + i * 3_600_000_000,
        )
        .await
        .unwrap();
        let id2 = file_list::add_job(
            "default",
            StreamType::Logs,
            "stream_0",
            base_ts + i * 3_600_000_000,
        )
        .await
        .unwrap();
        assert_eq!(id1, id2);
    }
    let bench_f_ms = t.elapsed().as_secs_f64() * 1000.0;
    let (c2, r2, _) = db_counters().await;
    println!(
        "[BENCH F] add_job x200 (100 new + 100 dup): {:.2} ms ({:.3} ms/call), delta commits={}, rollbacks={}",
        bench_f_ms,
        bench_f_ms / 200.0,
        c2 - c1,
        r2 - r1
    );

    // =========================================================================
    // 5. Verify Query Plans (EXPLAIN ANALYZE BUFFERS) for Custom AND Generic Plans
    // =========================================================================
    let plan_prefetch = explain_plan_lines(
        sqlx::query(
            "EXPLAIN (ANALYZE, BUFFERS) SELECT id, object_key, size FROM wal_segments WHERE id > 49744 AND status < 2 ORDER BY id ASC LIMIT 1000",
        )
        .fetch_all(&pool)
        .await
        .unwrap(),
    );
    println!("[PLAN list_unbuilt_prefetch_after]\n{plan_prefetch}");
    assert!(
        plan_prefetch.contains("Index Only Scan using wal_segments_unbuilt_id_idx"),
        "expected Index Only Scan on wal_segments_unbuilt_id_idx, got:\n{plan_prefetch}"
    );

    // Verify generic plan (plan_cache_mode = force_generic_plan) for wal_segments ANY($1) and
    // partitioned UNNEST UPDATE
    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query(
        "PREPARE ws_hb (bigint, text, smallint, bigint[]) AS \
         UPDATE wal_segments SET updated_at = $1 WHERE builder_node = $2 AND status = $3 AND id = ANY($4)",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let plan_ws_generic = explain_plan_lines(
        sqlx::query("EXPLAIN (ANALYZE, BUFFERS) EXECUTE ws_hb(1, 'builder-1', 1, ARRAY[49201, 49203, 49205]::bigint[])")
            .fetch_all(&mut *conn)
            .await
            .unwrap(),
    );
    println!("[GENERIC PLAN wal_segments heartbeat ANY($4)]\n{plan_ws_generic}");
    assert!(
        plan_ws_generic.contains("wal_segments_pkey"),
        "generic plan for wal_segments heartbeat must use wal_segments_pkey, got:\n{plan_ws_generic}"
    );

    sqlx::query("SET plan_cache_mode = force_custom_plan")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query(
        "PREPARE fl_bloom (bigint, text, text, bigint, bigint[], bigint[], bigint[]) AS \
         UPDATE file_list SET bloom_ver = $1 \
         FROM UNNEST($5::bigint[], $6::bigint[], $7::bigint[]) AS v(id, index_generation, index_size) \
         WHERE file_list.stream = $2 AND file_list.date = $3 AND file_list.bloom_ver = $4 \
           AND file_list.id = v.id AND file_list.index_generation = v.index_generation AND file_list.index_size = v.index_size",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let plan_fl_custom = explain_plan_lines(
        sqlx::query(
            "EXPLAIN (ANALYZE, BUFFERS) EXECUTE fl_bloom(999, 'default/logs/stream_0', '2026/11/15/10', 0, ARRAY[1,2,3]::bigint[], ARRAY[0,0,0]::bigint[], ARRAY[65536,65536,65536]::bigint[])",
        )
        .fetch_all(&mut *conn)
        .await
        .unwrap(),
    );
    println!("[CUSTOM PLAN file_list update_bloom_ver_from UNNEST]\n{plan_fl_custom}");
    assert!(
        plan_fl_custom.contains("file_list_p_20261115")
            && !plan_fl_custom.contains("file_list_p_20261101")
            && !plan_fl_custom.contains("file_list_p_20261130"),
        "custom plan for update_bloom_ver_from must prune to ONLY file_list_p_20261115, got:\n{plan_fl_custom}"
    );
    sqlx::query("DEALLOCATE ALL")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("RESET plan_cache_mode")
        .execute(&mut *conn)
        .await
        .unwrap();

    println!("[TOTAL PGSS DISTINCT] {}", pgss_distinct_count().await);
}
