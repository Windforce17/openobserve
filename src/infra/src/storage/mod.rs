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
    fmt::Debug,
    ops::Range,
    sync::{Arc, LazyLock as Lazy},
};

use async_trait::async_trait;
use bytes::{Bytes, buf::Buf};
use config::{
    get_config, is_local_disk_storage,
    meta::stream::{FileKey, FileMeta},
    metrics,
};
use datafusion::parquet::{data_type::AsBytes, file::metadata::ParquetMetaData};
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use hashbrown::HashMap;
use object_store::{
    Attribute, AttributeValue, Attributes, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result, WriteMultipart, path::Path,
};
use parquet::file::metadata::{FooterTail, ParquetMetaDataReader};

pub mod accounts;
mod local;
mod remote;
pub mod wal;

pub use remote::test_config as test_remote_config;

pub const CONCURRENT_REQUESTS: usize = 1000;

static MULTI_ACCOUNTS: Lazy<Box<dyn ObjectStoreExt>> = Lazy::new(accounts::default);

// Create a wrapper trait that extends ObjectStore
#[async_trait]
pub trait ObjectStoreExt: std::fmt::Display + Send + Sync + Debug + 'static {
    fn get_account(&self, org_id: &str, file: &str) -> Option<String>;
    async fn add_account(&self, key: String, acc: Box<dyn ObjectStore>);
    async fn put(&self, account: &str, location: &Path, payload: PutPayload) -> Result<PutResult>;
    async fn put_opts(
        &self,
        account: &str,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult>;
    async fn put_multipart(
        &self,
        account: &str,
        location: &Path,
    ) -> Result<Box<dyn MultipartUpload>>;
    async fn put_multipart_opts(
        &self,
        account: &str,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>>;
    async fn get(&self, account: &str, location: &Path) -> Result<GetResult>;
    async fn get_opts(
        &self,
        account: &str,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult>;
    async fn get_range(&self, account: &str, location: &Path, range: Range<u64>) -> Result<Bytes>;
    async fn get_ranges(
        &self,
        account: &str,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>>;
    async fn head(&self, account: &str, location: &Path) -> Result<ObjectMeta>;
    async fn delete(&self, account: &str, location: &Path) -> Result<()>;
    async fn delete_stream(
        &self,
        account: &str,
        locations: BoxStream<'static, Result<Path>>,
    ) -> Result<Vec<Path>>;
    fn list(&self, account: &str, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>>;
    fn list_with_offset(
        &self,
        account: &str,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>>;
    async fn list_with_delimiter(&self, account: &str, prefix: Option<&Path>)
    -> Result<ListResult>;
    async fn copy(&self, account: &str, from: &Path, to: &Path) -> Result<()>;
    async fn rename(&self, account: &str, from: &Path, to: &Path) -> Result<()>;
    async fn copy_if_not_exists(&self, account: &str, from: &Path, to: &Path) -> Result<()>;
    async fn rename_if_not_exists(&self, account: &str, from: &Path, to: &Path) -> Result<()>;
}

fn get_org_storage_key(org_id: &str) -> String {
    format!("{org_id}:default")
}

pub async fn list(account: &str, prefix: &str) -> Result<Vec<String>> {
    // never panic here: callers run inside long-lived jobs (compactor bloom
    // builder, GC) and handle an `Err` by skipping the step for this pass
    MULTI_ACCOUNTS
        .list(account, Some(&prefix.into()))
        .map_ok(|meta| meta.location.to_string())
        .try_collect::<Vec<String>>()
        .await
}

/// List the immediate child "directories" (common prefixes) under `prefix`
/// using a `/` delimiter, without recursing into them. This is cheap compared
/// to [`list`] for large prefixes because it only returns directory names, not
/// every object underneath.
///
/// Returned prefixes are full storage keys (they may carry the
/// `ZO_S3_BUCKET_PREFIX`) and do not include a trailing slash.
pub async fn list_dirs(account: &str, prefix: &str) -> Result<Vec<String>> {
    let res = MULTI_ACCOUNTS
        .list_with_delimiter(account, Some(&prefix.into()))
        .await?;
    Ok(res
        .common_prefixes
        .into_iter()
        .map(|p| p.to_string())
        .collect())
}

pub fn get_account(org_id: &str, file: &str) -> Option<String> {
    MULTI_ACCOUNTS.get_account(org_id, file)
}

pub async fn add_account(org_id: &str, acc: Box<dyn ObjectStore>) {
    let key = get_org_storage_key(org_id);
    MULTI_ACCOUNTS.add_account(key, acc).await;
}

pub async fn get(account: &str, file: &str) -> Result<GetResult> {
    MULTI_ACCOUNTS.get(account, &file.into()).await
}

pub async fn get_opts(account: &str, file: &str, options: GetOptions) -> Result<GetResult> {
    MULTI_ACCOUNTS
        .get_opts(account, &file.into(), options)
        .await
}

pub async fn get_range(account: &str, file: &str, range: Range<u64>) -> Result<bytes::Bytes> {
    MULTI_ACCOUNTS.get_range(account, &file.into(), range).await
}

pub async fn get_ranges(
    account: &str,
    file: &str,
    ranges: &[Range<u64>],
) -> Result<Vec<bytes::Bytes>> {
    MULTI_ACCOUNTS
        .get_ranges(account, &file.into(), ranges)
        .await
}

pub async fn head(account: &str, file: &str) -> Result<ObjectMeta> {
    MULTI_ACCOUNTS.head(account, &file.into()).await
}

/// Whether an error (possibly wrapped/reformatted through anyhow layers)
/// means "the object does not exist in the store" — the signal an S3
/// lifecycle expiry leaves behind on a still-listed file (M19).
///
/// Checks the preserved error chain for a typed
/// [`object_store::Error::NotFound`] first; falls back to matching the
/// ALTERNATE-formatted text (`{e:#}` walks the chain, and layers that
/// reformat instead of wrapping embed the inner `... not found ...`
/// display verbatim). Timeouts / throttles / permission errors never
/// carry either signal, so they are never misclassified.
pub fn is_not_found_error(e: &anyhow::Error) -> bool {
    if e.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<object_store::Error>(),
            Some(object_store::Error::NotFound { .. })
        )
    }) {
        return true;
    }
    format!("{e:#}").to_lowercase().contains("not found")
}

pub async fn get_bytes(account: &str, file: &str) -> Result<bytes::Bytes> {
    let data = get(account, file).await?;
    data.bytes().await
}

pub async fn get_opts_bytes(
    account: &str,
    file: &str,
    options: GetOptions,
) -> Result<bytes::Bytes> {
    let data = get_opts(account, file, options).await?;
    data.bytes().await
}

pub async fn put(account: &str, file: &str, data: bytes::Bytes) -> Result<()> {
    let multi_part_upload_size = get_config().s3.multi_part_upload_size;
    if multi_part_upload_size > 0 && multi_part_upload_size < bytes_size_in_mb(&data) as usize {
        put_multipart(account, file, data).await?;
    } else {
        MULTI_ACCOUNTS
            .put(account, &file.into(), data.into())
            .await?;
    }
    Ok(())
}

async fn put_multipart(account: &str, file: &str, data: bytes::Bytes) -> Result<()> {
    let path = Path::from(file);
    let upload = MULTI_ACCOUNTS.put_multipart(account, &path).await?;
    let mut write = WriteMultipart::new(upload);
    write.write(data.as_bytes());
    write.finish().await?;
    Ok(())
}

fn compliance_attributes_for(provider: &str, server_url: &str) -> Attributes {
    if provider
        .split(',')
        .any(|p| config::is_cos_endpoint(p, ""))
        || server_url
            .split(',')
            .any(|u| config::is_cos_endpoint("", u))
    {
        // Multi-AZ COS buckets reject single-AZ storage classes (e.g. STANDARD_IA)
        // with `400 SAZOperationNotSupportOnMAZBucket`.
        return Attributes::new();
    }
    match provider.trim().to_ascii_lowercase().as_str() {
        "aws" | "s3" => Attributes::from_iter([(
            Attribute::StorageClass,
            AttributeValue::from("STANDARD_IA".to_string()),
        )]),
        "gcs" | "gcp" => Attributes::from_iter([(
            Attribute::StorageClass,
            AttributeValue::from("NEARLINE".to_string()),
        )]),
        "azure" => Attributes::from_iter([(
            Attribute::StorageClass,
            AttributeValue::from("Cool".to_string()),
        )]),
        _ => Attributes::new(),
    }
}

fn pick_account_field(raw: &str, idx: usize) -> &str {
    let mut parts = raw.split(',').map(str::trim);
    let first = parts.next().unwrap_or("");
    if idx == 0 {
        first
    } else {
        parts.nth(idx - 1).unwrap_or(first)
    }
}

fn compliance_attributes_for_account(s3: &config::S3, account: &str) -> Attributes {
    let idx = if account.is_empty() || account == "default" {
        0
    } else {
        s3.accounts
            .split(',')
            .position(|a| a.trim() == account)
            .unwrap_or(0)
    };
    compliance_attributes_for(
        pick_account_field(s3.provider.as_str(), idx),
        pick_account_field(s3.server_url.as_str(), idx),
    )
}

fn compliance_attributes(account: &str) -> Attributes {
    compliance_attributes_for_account(&get_config().s3, account)
}

/// Stream a LOCAL file to object storage without materializing it in
/// memory: bounded multipart (16 MiB chunks, at most 4 in flight). The
/// compactor's spooled merge outputs (multi-GB `.vix` containers) upload
/// through this — the whole-object [`put`] would hold the container in RAM.
pub async fn put_file(account: &str, file: &str, local_path: &std::path::Path) -> Result<()> {
    put_file_opts(account, file, local_path, PutMultipartOptions::default()).await
}

/// [`put_file`] with the compliance storage-class attributes.
pub async fn put_file_with_compliance(
    account: &str,
    file: &str,
    local_path: &std::path::Path,
) -> Result<()> {
    let opts = PutMultipartOptions {
        attributes: compliance_attributes(account),
        ..Default::default()
    };
    put_file_opts(account, file, local_path, opts).await
}

async fn put_file_opts(
    account: &str,
    file: &str,
    local_path: &std::path::Path,
    opts: PutMultipartOptions,
) -> Result<()> {
    use tokio::io::AsyncReadExt;
    const CHUNK: usize = 16 * 1024 * 1024;
    let path = Path::from(file);
    let upload = MULTI_ACCOUNTS
        .put_multipart_opts(account, &path, opts)
        .await?;
    let mut write = WriteMultipart::new_with_chunk_size(upload, CHUNK);
    let mut reader =
        tokio::fs::File::open(local_path)
            .await
            .map_err(|e| object_store::Error::Generic {
                store: "put_file",
                source: format!("open local file {local_path:?}: {e}").into(),
            })?;
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = reader
            .read(&mut buf)
            .await
            .map_err(|e| object_store::Error::Generic {
                store: "put_file",
                source: format!("read local file {local_path:?}: {e}").into(),
            })?;
        if n == 0 {
            break;
        }
        write.wait_for_capacity(4).await?;
        write.write(&buf[..n]);
    }
    write.finish().await?;
    Ok(())
}

pub async fn put_with_compliance(account: &str, file: &str, data: bytes::Bytes) -> Result<()> {
    let cfg = get_config();
    let attrs = compliance_attributes(account);
    let multi_part_upload_size = cfg.s3.multi_part_upload_size;
    if multi_part_upload_size > 0 && multi_part_upload_size < bytes_size_in_mb(&data) as usize {
        let opts = PutMultipartOptions {
            attributes: attrs,
            ..Default::default()
        };
        put_multipart_opts(account, file, data, opts).await?;
    } else {
        let opts = PutOptions {
            attributes: attrs,
            ..Default::default()
        };
        MULTI_ACCOUNTS
            .put_opts(account, &file.into(), data.into(), opts)
            .await?;
    }
    Ok(())
}

/// Atomically create an immutable object, returning
/// [`object_store::Error::AlreadyExists`] rather than replacing existing
/// bytes. Generation-addressed VIX sidecars use this so an identifier
/// collision can never mutate another query's object.
///
/// This intentionally uses one conditional PUT instead of multipart upload:
/// multipart completion has no portable create-only precondition across the
/// supported object stores. VIX sidecars are already resident `Bytes`, so
/// this adds no process-memory copy.
pub async fn put_if_absent(
    account: &str,
    file: &str,
    data: bytes::Bytes,
    compliance: bool,
) -> Result<()> {
    let opts = PutOptions {
        mode: PutMode::Create,
        attributes: if compliance {
            compliance_attributes(account)
        } else {
            Attributes::new()
        },
        ..Default::default()
    };
    MULTI_ACCOUNTS
        .put_opts(account, &file.into(), data.into(), opts)
        .await?;
    Ok(())
}

async fn put_multipart_opts(
    account: &str,
    file: &str,
    data: bytes::Bytes,
    opts: PutMultipartOptions,
) -> Result<()> {
    let path = Path::from(file);
    let upload = MULTI_ACCOUNTS
        .put_multipart_opts(account, &path, opts)
        .await?;
    let mut write = WriteMultipart::new(upload);
    write.write(data.as_bytes());
    write.finish().await?;
    Ok(())
}

/// Delete one object and surface failures. Missing objects are already in
/// the desired state. Retirement/outbox consumers use this instead of
/// [`del`], whose legacy bulk contract logs per-object errors.
pub async fn delete(account: &str, file: &str) -> Result<()> {
    match MULTI_ACCOUNTS.delete(account, &Path::from(file)).await {
        Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(error),
    }
}

/// Delete files from the object store.
/// params: account, file
pub async fn del(files: Vec<(&str, &str)>) -> Result<()> {
    if files.is_empty() {
        return Ok(());
    }

    let start = std::time::Instant::now();
    let columns = files[0].1.split('/').collect::<Vec<&str>>();

    if !is_local_disk_storage() && get_config().s3.feature_bulk_delete {
        // group the files by account (convert to owned strings for 'static)
        let mut file_groups: HashMap<String, Vec<String>> = HashMap::new();
        for (account, file) in files {
            file_groups
                .entry(account.to_string())
                .or_insert_with(Vec::new)
                .push(file.to_string());
        }
        for (account, files) in file_groups {
            let files = futures::stream::iter(files)
                .map(|file| Ok(Path::from(file)))
                .boxed();
            match MULTI_ACCOUNTS.delete_stream(&account, files).await {
                Ok(files) => {
                    log::debug!("Deleted objects: {files:?}");
                    if columns.len() > 2 && columns[0] == "files" {
                        metrics::STORAGE_WRITE_REQUESTS
                            .with_label_values(&[columns[1], columns[2], "remote"])
                            .inc_by(files.len() as u64);
                    }
                }
                Err(e) => {
                    log::error!("Failed to delete objects: {e}");
                }
            }
        }
    } else {
        let storage_type = if is_local_disk_storage() {
            "local"
        } else {
            "remote"
        };
        let files = files
            .into_iter()
            .map(|(account, file)| (account, file.to_string()))
            .collect::<Vec<_>>();
        let files = futures::stream::iter(files);
        files
            .for_each_concurrent(get_config().limit.cpu_num, |(account, file)| async move {
                match MULTI_ACCOUNTS
                    .delete(account, &Path::from(file.as_str()))
                    .await
                {
                    Ok(_) => {
                        log::debug!("Deleted object: {file}");
                        let columns = file.split('/').collect::<Vec<&str>>();
                        if columns.len() > 2 && columns[0] == "files" {
                            metrics::STORAGE_WRITE_REQUESTS
                                .with_label_values(&[columns[1], columns[2], storage_type])
                                .inc();
                        }
                    }
                    Err(e) => {
                        // TODO: need a better solution for identifying the error
                        if file.ends_with(".result.json") {
                            // ignore search job file deletion error
                            log::debug!("Failed to delete object: {file}, error: {e:?}");
                        } else if !is_local_disk_storage() {
                            log::error!("Failed to delete object: {e}");
                        }
                    }
                }
            })
            .await;
    }

    if columns[0] == "files" {
        let time = start.elapsed().as_secs_f64();
        metrics::STORAGE_TIME
            .with_label_values(&[columns[1], columns[2], "del", "remote"])
            .inc_by(time);
    }

    Ok(())
}

pub async fn get_row_group_size(file: &FileKey) -> u32 {
    if let Some(row_group_size) = file.row_group_size {
        return row_group_size;
    }
    get_parquet_metadata(&file.account, &file.key)
        .await
        .ok()
        .and_then(|(_, meta)| meta.row_groups().iter().map(|rg| rg.num_rows()).max())
        .unwrap_or_default()
        .max(config::PARQUET_MAX_ROW_GROUP_SIZE as i64) as u32
}

pub async fn get_file_meta(account: &str, file: &str) -> Result<FileMeta, anyhow::Error> {
    let mut file_meta = FileMeta::default();
    let (file_size, parquet_meta) = get_parquet_metadata(account, file).await?;
    if let Some(metadata) = parquet_meta.file_metadata().key_value_metadata() {
        file_meta = metadata.as_slice().into();
    }
    file_meta.compressed_size = file_size as i64;
    Ok(file_meta)
}

async fn get_parquet_metadata(
    account: &str,
    file: &str,
) -> Result<(usize, Arc<ParquetMetaData>), anyhow::Error> {
    // get file info
    let info = head(account, file).await?;
    let file_size = info.size;

    // read metadata len
    let mut data = get_range(
        account,
        file,
        (file_size - parquet::file::FOOTER_SIZE as u64)..file_size,
    )
    .await?;
    let mut buf = [0_u8; parquet::file::FOOTER_SIZE];
    data.copy_to_slice(&mut buf);
    let metadata_len = FooterTail::try_from(buf).map(|f| f.metadata_length())?;

    // read metadata
    let data = get_range(
        account,
        file,
        (file_size - parquet::file::FOOTER_SIZE as u64 - metadata_len as u64)
            ..(file_size - parquet::file::FOOTER_SIZE as u64),
    )
    .await?;

    Ok((
        file_size as usize,
        Arc::new(ParquetMetaDataReader::decode_metadata(&data)?),
    ))
}

pub fn format_key(key: &str, with_prefix: bool) -> String {
    let cfg = get_config();
    if !is_local_disk_storage()
        && with_prefix
        && !cfg.s3.bucket_prefix.is_empty()
        && !key.starts_with(&cfg.s3.bucket_prefix)
    {
        format!("{}{}", cfg.s3.bucket_prefix, key)
    } else {
        key.to_string()
    }
}

pub async fn presign_url(
    key: &str,
    method: reqwest::Method,
    expires: std::time::Duration,
) -> anyhow::Result<url::Url> {
    if is_local_disk_storage() {
        return Err(anyhow::anyhow!(
            "presigned URLs not supported in local disk mode"
        ));
    }
    let (_, mut account_map) = accounts::parse_storage_config(&get_config().s3);
    let storage_config = account_map
        .remove("default")
        .ok_or_else(|| anyhow::anyhow!("no default storage account configured"))?;
    let signer =
        remote::build_signer(storage_config).map_err(|e| anyhow::anyhow!("build signer: {e}"))?;
    let path = format_key(key, true);
    signer
        .signed_url(method, &path.as_str().into(), expires)
        .await
        .map_err(|e| anyhow::anyhow!("presign: {e}"))
}

pub fn get_stream_from_file(file: &Path) -> Option<String> {
    // eg: files/default/logs/olympics/2023/08/21/08/a.parquet
    // eg: files/default/traces/default/2023/09/04/05/default/service_name=ingester/
    let parts = file.parts().collect::<Vec<_>>();
    if parts.len() < 9 || parts[0] != "files".into() {
        return None;
    }
    // 0 files
    // 1 org_id
    // 2 stream_type
    // 3 stream_name
    Some(parts[3].as_ref().to_string())
}

fn bytes_size_in_mb(b: &bytes::Bytes) -> f64 {
    b.len() as f64 / (1024.0 * 1024.0)
}

#[derive(Debug)]
pub enum Error {
    OutOfRange(String),
    BadRange(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OutOfRange(s) => write!(f, "Out of range: {s}"),
            Self::BadRange(s) => write!(f, "Bad range: {s}"),
        }
    }
}

impl From<Error> for object_store::Error {
    fn from(source: Error) -> Self {
        Self::Generic {
            store: "storage",
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                source.to_string(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_display_out_of_range() {
        let e = Error::OutOfRange("test".to_string());
        assert_eq!(e.to_string(), "Out of range: test");
    }

    #[test]
    fn test_error_display_bad_range() {
        let e = Error::BadRange("invalid".to_string());
        assert_eq!(e.to_string(), "Bad range: invalid");
    }

    #[test]
    fn test_get_stream_from_file_valid() {
        let path = Path::from("files/default/logs/olympics/2023/08/21/08/00/a.parquet");
        let stream = get_stream_from_file(&path);
        assert_eq!(stream, Some("olympics".to_string()));
    }

    #[test]
    fn test_get_stream_from_file_too_short_returns_none() {
        let path = Path::from("files/default/logs");
        assert_eq!(get_stream_from_file(&path), None);
    }

    #[test]
    fn test_get_stream_from_file_wrong_prefix_returns_none() {
        let path = Path::from("notfiles/default/logs/olympics/2023/08/21/08/00/a.parquet");
        assert_eq!(get_stream_from_file(&path), None);
    }

    #[test]
    fn test_bytes_size_in_mb_empty() {
        let b = bytes::Bytes::new();
        assert_eq!(bytes_size_in_mb(&b), 0.0);
    }

    #[test]
    fn test_bytes_size_in_mb_one_mb() {
        let data = vec![0u8; 1024 * 1024];
        let b = bytes::Bytes::from(data);
        let result = bytes_size_in_mb(&b);
        assert!((result - 1.0).abs() < 1e-9);
    }

    /// M19: not-found classification across the wrapping styles errors
    /// really travel through — typed chain, contexted chain, reformatted
    /// text — and never on other error classes.
    #[test]
    fn test_is_not_found_error_classification() {
        let not_found = || object_store::Error::NotFound {
            path: "files/o/logs/s/2021/01/02/00/a.vix".to_string(),
            source: Box::new(std::io::Error::new(std::io::ErrorKind::NotFound, "expired")),
        };
        // typed, direct
        assert!(is_not_found_error(&anyhow::Error::from(not_found())));
        // typed, under context layers (chain preserved)
        let contexted = anyhow::Error::from(not_found())
            .context("open docs blob")
            .context("merge input fetch");
        assert!(is_not_found_error(&contexted));
        // reformatted (chain broken, display text embedded)
        let reformatted = anyhow::anyhow!("vix open failed: {}", not_found());
        assert!(is_not_found_error(&reformatted));
        // other classes never classify
        assert!(!is_not_found_error(&anyhow::anyhow!(
            "vix range fetch timed out after 30s (ZO_VIX_FETCH_TIMEOUT)"
        )));
        let generic = object_store::Error::Generic {
            store: "s3",
            source: Box::new(std::io::Error::other("503 slow down")),
        };
        assert!(!is_not_found_error(&anyhow::Error::from(generic)));
    }

    #[test]
    fn test_compliance_attributes_skips_storage_class_for_cos() {
        assert!(
            compliance_attributes_for("cos", "https://b-123.cos.ap-beijing.myqcloud.com")
                .is_empty()
        );
        assert!(
            compliance_attributes_for("aws", "https://b-123.cos.ap-beijing.myqcloud.com")
                .is_empty()
        );
        let aws = compliance_attributes_for("aws", "https://s3.us-east-1.amazonaws.com");
        assert_eq!(
            aws.get(&Attribute::StorageClass),
            Some(&AttributeValue::from("STANDARD_IA".to_string()))
        );
        // Multi-account auto-detected COS (comma-separated server_url with fallback provider "aws").
        assert!(
            compliance_attributes_for(
                "aws",
                "https://cos.ap-beijing.myqcloud.com,https://cos.ap-shanghai.myqcloud.com"
            )
            .is_empty()
        );
        let multi_cos = config::S3 {
            accounts: "a,b".to_string(),
            provider: "aws,aws".to_string(),
            server_url: "https://cos.ap-beijing.myqcloud.com,https://cos.ap-shanghai.myqcloud.com"
                .to_string(),
            ..Default::default()
        };
        assert!(compliance_attributes_for_account(&multi_cos, "default").is_empty());
        assert!(compliance_attributes_for_account(&multi_cos, "a").is_empty());
        assert!(compliance_attributes_for_account(&multi_cos, "b").is_empty());
        let multi_cos_explicit = config::S3 {
            accounts: "a,b".to_string(),
            provider: "cos,cos".to_string(),
            server_url: "https://cos.ap-beijing.myqcloud.com,https://cos.ap-shanghai.myqcloud.com"
                .to_string(),
            ..Default::default()
        };
        assert!(compliance_attributes_for_account(&multi_cos_explicit, "default").is_empty());
        assert!(compliance_attributes_for_account(&multi_cos_explicit, "b").is_empty());
        let multi_aws = config::S3 {
            accounts: "a,b".to_string(),
            provider: "aws,aws".to_string(),
            server_url: "https://s3.us-east-1.amazonaws.com,https://s3.us-west-2.amazonaws.com"
                .to_string(),
            ..Default::default()
        };
        assert_eq!(
            compliance_attributes_for_account(&multi_aws, "b").get(&Attribute::StorageClass),
            Some(&AttributeValue::from("STANDARD_IA".to_string()))
        );
    }
}
