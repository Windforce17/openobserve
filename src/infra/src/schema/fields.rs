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

//! `schema_fields`: one row per field a stream registered outside its schema
//! value in `meta`.
//!
//! The `meta` value of a stream is its whole schema as one JSON document.
//! Adding a field to it reads, parses, merges, serializes and rewrites the
//! document under a stream-wide advisory lock, and every node then reloads
//! it: the cost of one new field grows with the number of fields the stream
//! already has. A row costs the same whatever the width of the stream.
//!
//! A row adds its field to the schema read from `meta`, or gives the field of
//! the same name its type (a widening; the wider of the two types stands, see
//! `overlay_fields`). The key is
//! `(stream, sha256(name))`: field names come from the ingested data and can
//! exceed what a PostgreSQL btree index entry holds.
//!
//! Concurrent registrations of one name are decided by the primary key: the
//! first committed row wins and the others read it back. Statements touch
//! their rows in `name_hash` order, so two registrations cannot deadlock.

use std::collections::HashMap;

use config::{
    get_config,
    meta::meta_store::MetaStore,
    metrics::DB_QUERY_NUMS,
    utils::{json, time::now_micros},
};
use datafusion::arrow::datatypes::Field;

use crate::errors::{Error, Result};

const TABLE: &str = "schema_fields";

/// One field to register for a stream.
#[derive(Clone, Debug)]
pub struct Candidate {
    /// The row to create when the stream has no row for the name. For a
    /// widening of a field that only exists in the `meta` value this is the
    /// field with its current type, so that the widening has a row to lock.
    pub insert: Field,
    /// The field the caller inferred from its data.
    pub wanted: Field,
}

/// What a registration found and left in the table for one [`Candidate`].
#[derive(Clone, Debug)]
pub struct Registered {
    /// The row once the candidate was created if absent.
    pub before: Field,
    /// The row at commit: `wanted` when it was widened, else `before`.
    pub after: Field,
}

struct Row {
    hash: String,
    insert_json: String,
    wanted_json: String,
}

fn use_postgres() -> bool {
    matches!(
        get_config().common.meta_store.as_str().into(),
        MetaStore::PostgreSQL
    )
}

fn name_hash(name: &str) -> String {
    sha256::digest(name)
}

fn encode(stream: &str, field: &Field) -> Result<String> {
    json::to_string(field).map_err(|e| {
        Error::Message(format!(
            "[SCHEMA_FIELDS] cannot serialize field {:?} of stream {stream}: {e}",
            field.name()
        ))
    })
}

fn decode(stream: &str, value: &str) -> Result<Field> {
    json::from_str(value).map_err(|e| {
        Error::Message(format!(
            "[SCHEMA_FIELDS] stream {stream} has a row that is not a field: {e}; row: {value:.200}"
        ))
    })
}

/// Rows of a listing grouped by stream. A row that does not decode is logged
/// and left out: one damaged row must not keep a node from starting.
fn group(rows: Vec<(String, String)>) -> HashMap<String, Vec<Field>> {
    let mut streams: HashMap<String, Vec<Field>> = HashMap::new();
    for (stream, value) in rows {
        match decode(&stream, &value) {
            Ok(field) => streams.entry(stream).or_default().push(field),
            Err(e) => log::error!("{e}; the row is ignored"),
        }
    }
    streams
}

/// Whether a row holding `registered` takes the type of `wanted`.
fn widens(registered: &Field, wanted: &Field, widen: bool) -> bool {
    widen
        && registered.data_type() != wanted.data_type()
        && super::is_widening_conversion(registered.data_type(), wanted.data_type())
}

/// Create the `schema_fields` table on the active backend. Idempotent.
pub async fn create_table() -> Result<()> {
    if use_postgres() {
        postgres::create_table().await
    } else {
        sqlite::create_table().await
    }
}

/// Register `candidates` for `stream` in one transaction and return, in the
/// order of `candidates`, the row each of them ended with. With `widen`, a
/// row whose type widens to the wanted type is updated to the wanted field;
/// otherwise the first registered type stays.
///
/// The flag returned is true when the transaction created or updated a row,
/// that is when other nodes have something to learn.
pub async fn register(
    stream: &str,
    candidates: &[Candidate],
    widen: bool,
) -> Result<(Vec<Registered>, bool)> {
    if candidates.is_empty() {
        return Ok((Vec::new(), false));
    }
    let mut rows = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        rows.push(Row {
            hash: name_hash(candidate.wanted.name()),
            insert_json: encode(stream, &candidate.insert)?,
            wanted_json: encode(stream, &candidate.wanted)?,
        });
    }
    // one lock order for every transaction
    let mut order = (0..rows.len()).collect::<Vec<_>>();
    order.sort_unstable_by(|a, b| rows[*a].hash.cmp(&rows[*b].hash));
    let sorted = order.iter().map(|i| &rows[*i]).collect::<Vec<_>>();
    let wanted = order
        .iter()
        .map(|i| &candidates[*i].wanted)
        .collect::<Vec<_>>();

    let (registered, changed) = if use_postgres() {
        postgres::register(stream, &sorted, &wanted, widen).await?
    } else {
        sqlite::register(stream, &sorted, &wanted, widen).await?
    };
    let mut result = vec![None; candidates.len()];
    for (position, registered) in order.into_iter().zip(registered) {
        result[position] = Some(registered);
    }
    Ok((
        result
            .into_iter()
            .map(|registered| registered.expect("one result per candidate"))
            .collect(),
        changed,
    ))
}

/// The rows of one stream.
pub async fn list_stream(stream: &str) -> Result<Vec<Field>> {
    let values = if use_postgres() {
        postgres::list_stream(stream).await?
    } else {
        sqlite::list_stream(stream).await?
    };
    let rows = values
        .into_iter()
        .map(|value| (stream.to_string(), value))
        .collect();
    Ok(group(rows).remove(stream).unwrap_or_default())
}

/// The rows of every stream, by stream.
pub async fn list_all() -> Result<HashMap<String, Vec<Field>>> {
    list_updated_since(i64::MIN).await
}

/// The rows created or updated at or after `updated_at` (microseconds), by
/// stream.
pub async fn list_updated_since(updated_at: i64) -> Result<HashMap<String, Vec<Field>>> {
    let rows = if use_postgres() {
        postgres::list_updated_since(updated_at).await?
    } else {
        sqlite::list_updated_since(updated_at).await?
    };
    Ok(group(rows))
}

/// Delete the rows of `names` in `stream`. Names without a row are ignored.
pub async fn delete(stream: &str, names: &[String]) -> Result<()> {
    if names.is_empty() {
        return Ok(());
    }
    let hashes = names.iter().map(|name| name_hash(name)).collect::<Vec<_>>();
    if use_postgres() {
        postgres::delete(stream, &hashes).await
    } else {
        sqlite::delete(stream, &hashes).await
    }
}

/// Delete every row of `stream`.
pub async fn delete_stream(stream: &str) -> Result<()> {
    if use_postgres() {
        postgres::delete_stream(stream).await
    } else {
        sqlite::delete_stream(stream).await
    }
}

/// The registration result of the rows read back in `name_hash` order.
/// `stored` holds `(name_hash, field)` of every candidate that has a row.
fn settle(
    stream: &str,
    rows: &[&Row],
    wanted: &[&Field],
    stored: Vec<(String, String)>,
    widen: bool,
) -> Result<Vec<(Registered, bool)>> {
    if stored.len() != rows.len() {
        // a concurrent field deletion removed a row between the insert and
        // the read; the caller retries the registration
        return Err(Error::Message(format!(
            "[SCHEMA_FIELDS] register stream={stream}: {} of {} rows were deleted during the registration",
            rows.len() - stored.len(),
            rows.len()
        )));
    }
    let mut settled = Vec::with_capacity(rows.len());
    for ((row, wanted), (hash, value)) in rows.iter().zip(wanted).zip(stored) {
        if row.hash != hash {
            return Err(Error::Message(format!(
                "[SCHEMA_FIELDS] register stream={stream}: read row {hash} where {} was registered",
                row.hash
            )));
        }
        let before = decode(stream, &value)?;
        if widens(&before, wanted, widen) {
            settled.push((
                Registered {
                    before,
                    after: (*wanted).clone(),
                },
                true,
            ));
        } else {
            settled.push((
                Registered {
                    after: before.clone(),
                    before,
                },
                false,
            ));
        }
    }
    Ok(settled)
}

mod postgres {
    use super::*;
    use crate::db::{
        IndexStatement,
        postgres::{CLIENT, CLIENT_DDL, CLIENT_RO, create_index},
    };

    fn error(operation: &str, stream: &str, e: sqlx::Error) -> Error {
        Error::Message(format!(
            "[SCHEMA_FIELDS] {operation} stream={stream} failed: {e}"
        ))
    }

    pub(super) async fn create_table() -> Result<()> {
        let pool = CLIENT_DDL.clone();
        DB_QUERY_NUMS.with_label_values(&["create", TABLE]).inc();
        sqlx::query(
            r#"
CREATE TABLE IF NOT EXISTS schema_fields
(
    stream     VARCHAR(1024) not null,
    name_hash  VARCHAR(64)   not null,
    field      TEXT          not null,
    updated_at BIGINT        not null,
    PRIMARY KEY (stream, name_hash)
);
        "#,
        )
        .execute(&pool)
        .await
        .map_err(|e| Error::Message(format!("[SCHEMA_FIELDS] create table failed: {e}")))?;
        create_index(IndexStatement::new(
            "schema_fields_updated_at_idx",
            TABLE,
            false,
            &["updated_at"],
        ))
        .await
    }

    pub(super) async fn register(
        stream: &str,
        rows: &[&Row],
        wanted: &[&Field],
        widen: bool,
    ) -> Result<(Vec<Registered>, bool)> {
        let now = now_micros();
        let hashes = rows.iter().map(|row| row.hash.as_str()).collect::<Vec<_>>();
        let inserts = rows
            .iter()
            .map(|row| row.insert_json.as_str())
            .collect::<Vec<_>>();
        let pool = CLIENT.clone();
        // dropping the transaction on an error path rolls it back
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| error("register (begin)", stream, e))?;
        DB_QUERY_NUMS.with_label_values(&["insert", TABLE]).inc();
        let inserted = sqlx::query(
            r#"
INSERT INTO schema_fields (stream, name_hash, field, updated_at)
SELECT $1, t.name_hash, t.field, $4
  FROM UNNEST($2::text[], $3::text[]) AS t(name_hash, field)
 ORDER BY t.name_hash
ON CONFLICT (stream, name_hash) DO NOTHING;"#,
        )
        .bind(stream)
        .bind(&hashes)
        .bind(&inserts)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| error("register (insert)", stream, e))?
        .rows_affected();
        DB_QUERY_NUMS.with_label_values(&["select", TABLE]).inc();
        let stored: Vec<(String, String)> = sqlx::query_as(
            r#"
SELECT name_hash, field FROM schema_fields
 WHERE stream = $1 AND name_hash = ANY($2)
 ORDER BY name_hash
   FOR UPDATE;"#,
        )
        .bind(stream)
        .bind(&hashes)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| error("register (read back)", stream, e))?;
        let settled = settle(stream, rows, wanted, stored, widen)?;
        let mut updated = 0;
        for (row, (_, widened)) in rows.iter().zip(&settled) {
            if !widened {
                continue;
            }
            DB_QUERY_NUMS.with_label_values(&["update", TABLE]).inc();
            sqlx::query(
                r#"UPDATE schema_fields SET field = $3, updated_at = $4 WHERE stream = $1 AND name_hash = $2;"#,
            )
            .bind(stream)
            .bind(&row.hash)
            .bind(&row.wanted_json)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(|e| error("register (widen)", stream, e))?;
            updated += 1;
        }
        tx.commit()
            .await
            .map_err(|e| error("register (commit)", stream, e))?;
        Ok((
            settled
                .into_iter()
                .map(|(registered, _)| registered)
                .collect(),
            inserted > 0 || updated > 0,
        ))
    }

    pub(super) async fn list_stream(stream: &str) -> Result<Vec<String>> {
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS.with_label_values(&["select", TABLE]).inc();
        sqlx::query_scalar(r#"SELECT field FROM schema_fields WHERE stream = $1;"#)
            .bind(stream)
            .fetch_all(&pool)
            .await
            .map_err(|e| error("list", stream, e))
    }

    pub(super) async fn list_updated_since(updated_at: i64) -> Result<Vec<(String, String)>> {
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS.with_label_values(&["select", TABLE]).inc();
        sqlx::query_as(r#"SELECT stream, field FROM schema_fields WHERE updated_at >= $1;"#)
            .bind(updated_at)
            .fetch_all(&pool)
            .await
            .map_err(|e| error(&format!("list updated_at>={updated_at}"), "*", e))
    }

    pub(super) async fn delete(stream: &str, hashes: &[String]) -> Result<()> {
        let pool = CLIENT.clone();
        DB_QUERY_NUMS.with_label_values(&["delete", TABLE]).inc();
        sqlx::query(r#"DELETE FROM schema_fields WHERE stream = $1 AND name_hash = ANY($2);"#)
            .bind(stream)
            .bind(hashes)
            .execute(&pool)
            .await
            .map_err(|e| error("delete fields", stream, e))?;
        Ok(())
    }

    pub(super) async fn delete_stream(stream: &str) -> Result<()> {
        let pool = CLIENT.clone();
        DB_QUERY_NUMS.with_label_values(&["delete", TABLE]).inc();
        sqlx::query(r#"DELETE FROM schema_fields WHERE stream = $1;"#)
            .bind(stream)
            .execute(&pool)
            .await
            .map_err(|e| error("delete", stream, e))?;
        Ok(())
    }
}

mod sqlite {
    use super::*;
    use crate::db::{
        IndexStatement,
        sqlite::{CLIENT_RO, CLIENT_RW, create_index},
    };

    fn error(operation: &str, stream: &str, e: sqlx::Error) -> Error {
        Error::Message(format!(
            "[SCHEMA_FIELDS] {operation} stream={stream} failed: {e}"
        ))
    }

    pub(super) async fn create_table() -> Result<()> {
        {
            let client = CLIENT_RW.clone();
            let client = client.lock().await;
            DB_QUERY_NUMS.with_label_values(&["create", TABLE]).inc();
            sqlx::query(
                r#"
CREATE TABLE IF NOT EXISTS schema_fields
(
    stream     VARCHAR(1024) not null,
    name_hash  VARCHAR(64)   not null,
    field      TEXT          not null,
    updated_at BIGINT        not null,
    PRIMARY KEY (stream, name_hash)
);
        "#,
            )
            .execute(&*client)
            .await
            .map_err(|e| Error::Message(format!("[SCHEMA_FIELDS] create table failed: {e}")))?;
            // lock released before create_index (it takes the same lock)
        }
        create_index(IndexStatement::new(
            "schema_fields_updated_at_idx",
            TABLE,
            false,
            &["updated_at"],
        ))
        .await
    }

    pub(super) async fn register(
        stream: &str,
        rows: &[&Row],
        wanted: &[&Field],
        widen: bool,
    ) -> Result<(Vec<Registered>, bool)> {
        let now = now_micros();
        // the RW mutex serializes this transaction against every other
        // in-process writer
        let client = CLIENT_RW.clone();
        let client = client.lock().await;
        let mut tx = client
            .begin()
            .await
            .map_err(|e| error("register (begin)", stream, e))?;
        let mut changed = false;
        let mut stored = Vec::with_capacity(rows.len());
        for row in rows {
            DB_QUERY_NUMS.with_label_values(&["insert", TABLE]).inc();
            let inserted = sqlx::query(
                r#"INSERT OR IGNORE INTO schema_fields (stream, name_hash, field, updated_at) VALUES ($1, $2, $3, $4);"#,
            )
            .bind(stream)
            .bind(&row.hash)
            .bind(&row.insert_json)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(|e| error("register (insert)", stream, e))?
            .rows_affected();
            changed |= inserted > 0;
            DB_QUERY_NUMS.with_label_values(&["select", TABLE]).inc();
            let value: Option<String> = sqlx::query_scalar(
                r#"SELECT field FROM schema_fields WHERE stream = $1 AND name_hash = $2;"#,
            )
            .bind(stream)
            .bind(&row.hash)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| error("register (read back)", stream, e))?;
            if let Some(value) = value {
                stored.push((row.hash.clone(), value));
            }
        }
        let settled = settle(stream, rows, wanted, stored, widen)?;
        for (row, (_, widened)) in rows.iter().zip(&settled) {
            if !widened {
                continue;
            }
            DB_QUERY_NUMS.with_label_values(&["update", TABLE]).inc();
            sqlx::query(
                r#"UPDATE schema_fields SET field = $3, updated_at = $4 WHERE stream = $1 AND name_hash = $2;"#,
            )
            .bind(stream)
            .bind(&row.hash)
            .bind(&row.wanted_json)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(|e| error("register (widen)", stream, e))?;
            changed = true;
        }
        tx.commit()
            .await
            .map_err(|e| error("register (commit)", stream, e))?;
        Ok((
            settled
                .into_iter()
                .map(|(registered, _)| registered)
                .collect(),
            changed,
        ))
    }

    pub(super) async fn list_stream(stream: &str) -> Result<Vec<String>> {
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS.with_label_values(&["select", TABLE]).inc();
        sqlx::query_scalar(r#"SELECT field FROM schema_fields WHERE stream = $1;"#)
            .bind(stream)
            .fetch_all(&pool)
            .await
            .map_err(|e| error("list", stream, e))
    }

    pub(super) async fn list_updated_since(updated_at: i64) -> Result<Vec<(String, String)>> {
        let pool = CLIENT_RO.clone();
        DB_QUERY_NUMS.with_label_values(&["select", TABLE]).inc();
        sqlx::query_as(r#"SELECT stream, field FROM schema_fields WHERE updated_at >= $1;"#)
            .bind(updated_at)
            .fetch_all(&pool)
            .await
            .map_err(|e| error(&format!("list updated_at>={updated_at}"), "*", e))
    }

    pub(super) async fn delete(stream: &str, hashes: &[String]) -> Result<()> {
        let client = CLIENT_RW.clone();
        let client = client.lock().await;
        for hash in hashes {
            DB_QUERY_NUMS.with_label_values(&["delete", TABLE]).inc();
            sqlx::query(r#"DELETE FROM schema_fields WHERE stream = $1 AND name_hash = $2;"#)
                .bind(stream)
                .bind(hash)
                .execute(&*client)
                .await
                .map_err(|e| error("delete fields", stream, e))?;
        }
        Ok(())
    }

    pub(super) async fn delete_stream(stream: &str) -> Result<()> {
        let client = CLIENT_RW.clone();
        let client = client.lock().await;
        DB_QUERY_NUMS.with_label_values(&["delete", TABLE]).inc();
        sqlx::query(r#"DELETE FROM schema_fields WHERE stream = $1;"#)
            .bind(stream)
            .execute(&*client)
            .await
            .map_err(|e| error("delete", stream, e))?;
        Ok(())
    }
}

/// The table on the backend this test process is configured for (sqlite,
/// or postgres with ZO_META_STORE=postgres and ZO_META_POSTGRES_DSN set),
/// with no row left for `stream` by an earlier run.
#[cfg(test)]
pub(crate) async fn test_setup(stream: &str) {
    static READY: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    READY
        .get_or_init(|| async {
            std::fs::create_dir_all(&get_config().common.data_db_dir)
                .expect("create data_db_dir for tests");
            create_table().await.expect("create schema_fields table");
        })
        .await;
    delete_stream(stream)
        .await
        .expect("clear the rows of the test stream");
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::DataType;

    use super::*;

    fn field(name: &str, data_type: DataType) -> Field {
        Field::new(name, data_type, true)
    }

    fn new_field(name: &str, data_type: DataType) -> Candidate {
        Candidate {
            insert: field(name, data_type.clone()),
            wanted: field(name, data_type),
        }
    }

    fn retyped(name: &str, from: DataType, to: DataType) -> Candidate {
        Candidate {
            insert: field(name, from),
            wanted: field(name, to),
        }
    }

    async fn types(stream: &str) -> Vec<(String, DataType)> {
        let mut types = list_stream(stream)
            .await
            .unwrap()
            .into_iter()
            .map(|field| (field.name().clone(), field.data_type().clone()))
            .collect::<Vec<_>>();
        types.sort_by(|a, b| a.0.cmp(&b.0));
        types
    }

    #[tokio::test]
    async fn first_registered_type_stays_without_widening() {
        let stream = "test_org/logs/first_type";
        test_setup(stream).await;

        let (registered, changed) = register(stream, &[new_field("a", DataType::Int64)], false)
            .await
            .unwrap();
        assert!(changed);
        assert_eq!(registered[0].before.data_type(), &DataType::Int64);
        assert_eq!(registered[0].after.data_type(), &DataType::Int64);

        // a second node infers another type for the same name
        let (registered, changed) = register(
            stream,
            &[
                new_field("b", DataType::Boolean),
                new_field("a", DataType::Utf8),
            ],
            false,
        )
        .await
        .unwrap();
        assert!(changed, "b is new");
        // results follow the order of the candidates
        assert_eq!(registered[0].after, field("b", DataType::Boolean));
        assert_eq!(registered[1].before, field("a", DataType::Int64));
        assert_eq!(registered[1].after, field("a", DataType::Int64));

        let (_, changed) = register(stream, &[new_field("a", DataType::Utf8)], false)
            .await
            .unwrap();
        assert!(!changed, "nothing for other nodes to learn");
        assert_eq!(
            types(stream).await,
            vec![
                ("a".to_string(), DataType::Int64),
                ("b".to_string(), DataType::Boolean)
            ]
        );
    }

    #[tokio::test]
    async fn widening_retypes_the_row_and_never_narrows_it() {
        let stream = "test_org/logs/widening";
        test_setup(stream).await;

        // `n` exists only in the meta value as Int64: the candidate creates
        // its row with that type and widens it
        let (registered, changed) = register(
            stream,
            &[retyped("n", DataType::Int64, DataType::Float64)],
            true,
        )
        .await
        .unwrap();
        assert!(changed);
        assert_eq!(registered[0].before.data_type(), &DataType::Int64);
        assert_eq!(registered[0].after.data_type(), &DataType::Float64);

        // a node with a stale cache still believes Int64 and wants Utf8
        let (registered, changed) = register(
            stream,
            &[retyped("n", DataType::Int64, DataType::Utf8)],
            true,
        )
        .await
        .unwrap();
        assert!(changed);
        assert_eq!(registered[0].before.data_type(), &DataType::Float64);
        assert_eq!(registered[0].after.data_type(), &DataType::Utf8);

        // Utf8 -> Float64 is not a widening
        let (registered, changed) = register(
            stream,
            &[retyped("n", DataType::Utf8, DataType::Float64)],
            true,
        )
        .await
        .unwrap();
        assert!(!changed);
        assert_eq!(registered[0].after.data_type(), &DataType::Utf8);
        assert_eq!(types(stream).await, vec![("n".to_string(), DataType::Utf8)]);
    }

    #[tokio::test]
    async fn names_longer_than_an_index_entry_are_distinct_rows() {
        let stream = "test_org/logs/long_names";
        test_setup(stream).await;
        // longer than the 2,704 bytes a postgres btree entry may hold, and
        // equal on every byte but the last
        let prefix = "request.querystring.".to_string() + &"x".repeat(9000);
        let names = [
            format!("{prefix}a"),
            format!("{prefix}b"),
            "héllo wörld".into(),
        ];
        let candidates = names
            .iter()
            .map(|name| new_field(name, DataType::Utf8))
            .collect::<Vec<_>>();
        let (registered, changed) = register(stream, &candidates, false).await.unwrap();
        assert!(changed);
        assert_eq!(registered.len(), 3);
        let mut listed = types(stream)
            .await
            .into_iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>();
        let mut expected = names.to_vec();
        listed.sort();
        expected.sort();
        assert_eq!(listed, expected);
    }

    #[tokio::test]
    async fn deletes_and_listings_are_scoped_to_their_stream() {
        let (stream, other) = ("test_org/logs/scoped", "test_org/logs/scoped_other");
        test_setup(stream).await;
        test_setup(other).await;
        let before = now_micros();
        register(
            stream,
            &[
                new_field("a", DataType::Int64),
                new_field("b", DataType::Int64),
            ],
            false,
        )
        .await
        .unwrap();
        register(other, &[new_field("a", DataType::Utf8)], false)
            .await
            .unwrap();

        let recent = list_updated_since(before).await.unwrap();
        assert_eq!(recent.get(stream).map(Vec::len), Some(2));
        assert_eq!(recent.get(other).map(Vec::len), Some(1));
        let later = list_updated_since(now_micros() + 60_000_000).await.unwrap();
        assert!(!later.contains_key(stream) && !later.contains_key(other));
        assert_eq!(list_all().await.unwrap().get(stream).map(Vec::len), Some(2));

        delete(stream, &["a".to_string(), "missing".to_string()])
            .await
            .unwrap();
        assert_eq!(
            types(stream).await,
            vec![("b".to_string(), DataType::Int64)]
        );
        assert_eq!(types(other).await, vec![("a".to_string(), DataType::Utf8)]);

        delete_stream(stream).await.unwrap();
        assert!(types(stream).await.is_empty());
        assert_eq!(types(other).await.len(), 1);
    }

    /// Nodes that meet the same new fields at the same time, each with its
    /// own inferred type and its own field order, all end with the same
    /// types and none of them fails (lock order) or loses a field.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_registrations_agree_on_one_type_per_field() {
        const NODES: usize = 12;
        const FIELDS: usize = 64;
        for (stream, widen) in [
            ("test_org/logs/concurrent_pinned", false),
            ("test_org/logs/concurrent_widen", true),
        ] {
            test_setup(stream).await;
            let mut nodes = Vec::new();
            for node in 0..NODES {
                let data_type = if node % 2 == 0 {
                    DataType::Int64
                } else {
                    DataType::Utf8
                };
                // overlapping subsets, each node in its own order
                let mut candidates = (0..FIELDS)
                    .filter(|i| (i + node) % 4 != 0)
                    .map(|i| new_field(&format!("f{i:03}"), data_type.clone()))
                    .collect::<Vec<_>>();
                let shift = node * 5 % candidates.len();
                candidates.rotate_left(shift);
                if node % 3 == 0 {
                    candidates.reverse();
                }
                nodes.push(tokio::spawn(async move {
                    let registered = register(stream, &candidates, widen).await;
                    (candidates, registered)
                }));
            }
            let mut answers: HashMap<String, Vec<DataType>> = HashMap::new();
            for node in nodes {
                let (candidates, registered) = node.await.unwrap();
                let (registered, _) = registered.expect("a registration failed");
                assert_eq!(registered.len(), candidates.len());
                for (candidate, registered) in candidates.iter().zip(registered) {
                    assert_eq!(candidate.wanted.name(), registered.after.name());
                    answers
                        .entry(registered.after.name().clone())
                        .or_default()
                        .push(registered.after.data_type().clone());
                }
            }
            let stored = types(stream).await;
            assert_eq!(stored.len(), FIELDS);
            for (name, data_type) in stored {
                let answers = &answers[&name];
                if widen {
                    // Int64 widens to Utf8, never back: a node may have been
                    // answered Int64 before another one widened the row
                    assert_eq!(data_type, DataType::Utf8, "{name}");
                    assert!(answers.contains(&DataType::Utf8), "{name}");
                } else {
                    assert!(
                        answers.iter().all(|answer| answer == &data_type),
                        "{name}: stored {data_type}, nodes were answered {answers:?}"
                    );
                }
            }
        }
    }
}
