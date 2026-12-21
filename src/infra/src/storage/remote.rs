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

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use config::{get_config, metrics};
use futures::{StreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    limit::LimitStore, path::Path,
};

use crate::storage::CONCURRENT_REQUESTS;

// test only
const TEST_FILE: &str = "o2_test/check.txt";
const COS_FORBID_OVERWRITE_HEADER: &str = "x-cos-forbid-overwrite";

#[derive(Debug)]
pub struct StorageConfig {
    pub name: String,          // ZO_S3_ACCOUNTS
    pub provider: String,      // ZO_S3_PROVIDER
    pub server_url: String,    // ZO_S3_SERVER_URL
    pub region_name: String,   // ZO_S3_REGION_NAME
    pub access_key: String,    // ZO_S3_ACCESS_KEY
    pub secret_key: String,    // ZO_S3_SECRET_KEY
    pub bucket_name: String,   // ZO_S3_BUCKET_NAME
    pub bucket_prefix: String, // ZO_S3_BUCKET_PREFIX
}

pub struct Remote {
    client: LimitStore<Box<dyn object_store::ObjectStore>>,
    /// Dedicated S3 client for Tencent Cloud COS `PutMode::Create` (`put_if_absent`).
    ///
    /// COS ignores S3 `If-None-Match: *` and overwrites existing objects with `200 OK`.
    /// Sending `x-cos-forbid-overwrite: true` on a create-only client enforces atomic
    /// create semantics (`409 Conflict` -> `object_store::Error::AlreadyExists`) without
    /// affecting `PutMode::Overwrite` or forking `object_store`.
    ///
    /// Preconditions:
    /// 1. The COS bucket must NOT have versioning enabled (versioned buckets ignore
    ///    `x-cos-forbid-overwrite`).
    /// 2. Relies on `object_store` 0.14.2 NOT setting `.retry_on_conflict(true)` on
    ///    `PutMode::Create` (guarded by unit test
    ///    `cos_put_create_sends_forbid_overwrite_and_maps_409_without_retry`).
    create_client: Option<LimitStore<Box<dyn object_store::ObjectStore>>>,
    bucket_prefix: String,
}

impl Remote {
    pub fn name() -> &'static str {
        "remote"
    }

    pub fn new(config: StorageConfig) -> Self {
        let bucket_prefix = config.bucket_prefix.clone();
        let create_client = if config::is_cos_endpoint(&config.provider, &config.server_url) {
            Some(LimitStore::new(
                init_cos_create_client(&config),
                CONCURRENT_REQUESTS,
            ))
        } else {
            None
        };
        Self {
            client: LimitStore::new(init_client(&config), CONCURRENT_REQUESTS),
            create_client,
            bucket_prefix,
        }
    }

    /// Format the key with the bucket prefix for this specific Remote instance
    fn format_key(&self, key: &str) -> String {
        if !self.bucket_prefix.is_empty() && !key.starts_with(&self.bucket_prefix) {
            format!("{}{}", self.bucket_prefix, key)
        } else {
            key.to_string()
        }
    }
}

impl std::fmt::Debug for Remote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("storage for remote")
    }
}

impl std::fmt::Display for Remote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("storage for remote")
    }
}

#[async_trait]
impl ObjectStore for Remote {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let start = std::time::Instant::now();
        let file = location.to_string();
        let data_size = payload.content_length();
        let target_client = if matches!(opts.mode, PutMode::Create) {
            self.create_client.as_ref().unwrap_or(&self.client)
        } else {
            &self.client
        };
        match target_client
            .put_opts(&(self.format_key(&file).into()), payload, opts)
            .await
        {
            Ok(_) => {
                // metrics
                let columns = file.split('/').collect::<Vec<&str>>();
                if columns[0] == "files" {
                    metrics::STORAGE_WRITE_BYTES
                        .with_label_values(&[columns[1], columns[2], "remote"])
                        .inc_by(data_size as u64);
                    metrics::STORAGE_WRITE_REQUESTS
                        .with_label_values(&[columns[1], columns[2], "remote"])
                        .inc();
                    let time = start.elapsed().as_secs_f64();
                    metrics::STORAGE_TIME
                        .with_label_values(&[columns[1], columns[2], "put", "remote"])
                        .inc_by(time);
                }
                Ok(PutResult {
                    extensions: Default::default(),
                    e_tag: None,
                    version: None,
                })
            }
            Err(err) => {
                log::error!("[STORAGE] put_opts remote file: {file}, error: {err:?}");
                Err(err)
            }
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let file = location.to_string();
        match self
            .client
            .put_multipart_opts(&(self.format_key(&file).into()), opts)
            .await
        {
            Ok(r) => Ok(r),
            Err(err) => {
                log::error!("[STORAGE] put_multipart_opts remote file: {file}, error: {err:?}");
                Err(err)
            }
        }
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let start = std::time::Instant::now();
        let file = location.to_string();
        // Range downloads pin the generation with HEAD. Its metadata contains
        // the full object size, but no body bytes were transferred.
        let metadata_only = options.head && get_config().limit.file_download_io_metrics_enabled;
        let result = self
            .client
            .get_opts(&(self.format_key(&file).into()), options)
            .await
            .map_err(|e| {
                log::error!("[STORAGE] get_opts remote file: {file}, error: {e:?}");
                e
            })?;

        // metrics — use the actual returned range size, not the full file
        // size. For range / suffix GETs `result.meta.size` is the total file
        // length, which would over-count bytes by ~the file size each call.
        let mut data_len = result.range.end - result.range.start;
        if data_len == 0 {
            data_len = result.meta.size;
        }
        if metadata_only {
            data_len = 0;
        }
        let columns = file.split('/').collect::<Vec<&str>>();
        if columns[0] == "files" {
            metrics::STORAGE_READ_BYTES
                .with_label_values(&[columns[1], columns[2], "get_opts", "remote"])
                .inc_by(data_len);
            metrics::STORAGE_READ_REQUESTS
                .with_label_values(&[columns[1], columns[2], "get_opts", "remote"])
                .inc();
            let time = start.elapsed().as_secs_f64();
            metrics::STORAGE_TIME
                .with_label_values(&[columns[1], columns[2], "get_opts", "remote"])
                .inc_by(time);
        }

        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let prefix = self.bucket_prefix.clone();
        let formatted = locations
            .map(move |result| {
                result.map(|path| {
                    let key = path.as_ref().to_string();
                    if !prefix.is_empty() && !key.starts_with(&prefix) {
                        Path::from(format!("{}{}", prefix, key))
                    } else {
                        path
                    }
                })
            })
            .boxed();
        self.client.delete_stream(formatted)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let key = prefix.map(|p| p.as_ref());
        let prefix = self.format_key(key.unwrap_or(""));
        self.client.list(Some(&prefix.into()))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let key = prefix.map(|p| p.as_ref());
        let prefix = self.format_key(key.unwrap_or(""));
        self.client.list_with_delimiter(Some(&prefix.into())).await
    }

    async fn copy_opts(&self, _from: &Path, _to: &Path, _options: CopyOptions) -> Result<()> {
        Err(Error::NotImplemented {
            operation: "copy_opts".to_string(),
            implementer: Self::name().to_string(),
        })
    }
}

fn build_aws_client_options(s3: &config::S3) -> object_store::ClientOptions {
    let mut opts = object_store::ClientOptions::default()
        .with_connect_timeout(std::time::Duration::from_secs(s3.connect_timeout))
        .with_timeout(std::time::Duration::from_secs(s3.request_timeout))
        .with_allow_invalid_certificates(s3.allow_invalid_certificates)
        .with_allow_http(true);
    if s3.read_timeout > 0 {
        opts = opts.with_read_timeout(Duration::from_secs(s3.read_timeout));
    }
    if s3.pool_idle_timeout > 0 {
        // `object_store` defaults to `http1_only = true`, `randomize_addresses = true`,
        // and reqwest's 90s `pool_idle_timeout`. Override only when explicitly configured.
        opts = opts.with_pool_idle_timeout(Duration::from_secs(s3.pool_idle_timeout));
    }
    if s3.feature_http1_only {
        opts = opts.with_http1_only();
    }
    if s3.feature_http2_only {
        opts = opts.with_http2_only();
        if s3.keepalive_timeout > 0 {
            let ka = Duration::from_secs(s3.keepalive_timeout);
            opts = opts
                .with_http2_keep_alive_interval(ka)
                .with_http2_keep_alive_timeout(ka);
        }
    }
    if s3.max_idle_per_host > 0 {
        opts = opts.with_pool_max_idle_per_host(s3.max_idle_per_host)
    }
    opts
}

fn cos_forbid_overwrite_headers() -> reqwest::header::HeaderMap {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::HeaderName::from_static(COS_FORBID_OVERWRITE_HEADER),
        reqwest::header::HeaderValue::from_static("true"),
    );
    headers
}

fn init_aws_config(config: &StorageConfig) -> object_store::Result<object_store::aws::AmazonS3> {
    init_aws_config_with_headers(config, None)
}

fn init_aws_config_with_headers(
    config: &StorageConfig,
    default_headers: Option<reqwest::header::HeaderMap>,
) -> object_store::Result<object_store::aws::AmazonS3> {
    let cfg = get_config();
    let is_cos = config::is_cos_endpoint(&config.provider, &config.server_url);
    let mut opts = build_aws_client_options(&cfg.s3);
    if let Some(headers) = default_headers {
        opts = opts.with_default_headers(headers);
    }
    let force_hosted_style = cfg.s3.feature_force_hosted_style || is_cos;
    let retry_config = object_store::RetryConfig {
        max_retries: cfg.s3.max_retries,
        // this value is from the default arrow-rs object
        // https://github.com/apache/arrow-rs/blob/678517018ddfd21b202a94df13b06dfa1ab8a378/object_store/src/client/retry.rs#L171-L179
        retry_timeout: Duration::from_secs(3 * 60),
        backoff: object_store::BackoffConfig::default(),
    };
    let mut builder = object_store::aws::AmazonS3Builder::from_env()
        .with_client_options(opts)
        .with_bucket_name(&config.bucket_name)
        .with_retry(retry_config)
        .with_virtual_hosted_style_request(force_hosted_style)
        .with_disable_bulk_delete(!cfg.s3.feature_bulk_delete);
    if !config.server_url.is_empty() {
        let endpoint = if is_cos {
            config::normalize_cos_endpoint(&config.server_url, &config.bucket_name)
        } else {
            config.server_url.clone()
        };
        builder = builder.with_endpoint(endpoint);
    }
    if !config.region_name.is_empty() {
        builder = builder.with_region(&config.region_name);
    }
    if !config.access_key.is_empty() {
        builder = builder.with_access_key_id(&config.access_key);
    }
    if !config.secret_key.is_empty() {
        builder = builder.with_secret_access_key(&config.secret_key);
    }
    builder.build()
}

fn init_azure_config(
    config: &StorageConfig,
) -> object_store::Result<object_store::azure::MicrosoftAzure> {
    let cfg = get_config();
    let mut builder = object_store::azure::MicrosoftAzureBuilder::from_env()
        .with_client_options(
            object_store::ClientOptions::default()
                .with_connect_timeout(std::time::Duration::from_secs(cfg.s3.connect_timeout))
                .with_timeout(std::time::Duration::from_secs(cfg.s3.request_timeout))
                .with_allow_invalid_certificates(cfg.s3.allow_invalid_certificates),
        )
        .with_container_name(&config.bucket_name);
    if !config.access_key.is_empty() {
        builder = builder.with_account(&config.access_key);
    }
    if !config.secret_key.is_empty() {
        builder = builder.with_access_key(&config.secret_key);
    }
    if !config.server_url.is_empty() {
        builder = builder.with_endpoint(config.server_url.clone());
    }
    builder.build()
}

fn init_gcp_config(
    config: &StorageConfig,
) -> object_store::Result<object_store::gcp::GoogleCloudStorage> {
    let cfg = get_config();
    let mut builder = object_store::gcp::GoogleCloudStorageBuilder::from_env()
        .with_client_options(
            object_store::ClientOptions::default()
                .with_connect_timeout(std::time::Duration::from_secs(cfg.s3.connect_timeout))
                .with_timeout(std::time::Duration::from_secs(cfg.s3.request_timeout))
                .with_allow_invalid_certificates(cfg.s3.allow_invalid_certificates),
        )
        .with_bucket_name(&config.bucket_name);
    if !config.access_key.is_empty() {
        builder = builder.with_service_account_path(&config.access_key);
    }
    builder.build()
}

pub fn build_signer(
    config: StorageConfig,
) -> object_store::Result<Box<dyn object_store::signer::Signer + Send + Sync>> {
    let provider = config.provider.to_lowercase();
    match provider.as_str() {
        "aws" | "s3" | "" => init_aws_config(&config)
            .map(|s| Box::new(s) as Box<dyn object_store::signer::Signer + Send + Sync>),
        "gcs" | "gcp" => init_gcp_config(&config)
            .map(|s| Box::new(s) as Box<dyn object_store::signer::Signer + Send + Sync>),
        "azure" => init_azure_config(&config)
            .map(|s| Box::new(s) as Box<dyn object_store::signer::Signer + Send + Sync>),
        _ => init_aws_config(&config)
            .map(|s| Box::new(s) as Box<dyn object_store::signer::Signer + Send + Sync>),
    }
}

fn init_cos_create_client(config: &StorageConfig) -> Box<dyn object_store::ObjectStore> {
    match init_aws_config_with_headers(config, Some(cos_forbid_overwrite_headers())) {
        Ok(client) => Box::new(client),
        Err(e) => {
            panic!("cos create-only client init config error: {e:?}");
        }
    }
}

fn init_client(config: &StorageConfig) -> Box<dyn object_store::ObjectStore> {
    if get_config().common.print_key_config {
        log::info!("s3 init config: {config:?}");
    }

    let provider = config.provider.to_string();
    match provider.as_str() {
        "aws" | "s3" => match init_aws_config(config) {
            Ok(client) => Box::new(client),
            Err(e) => {
                panic!("s3 init config error: {e}");
            }
        },
        "azure" => match init_azure_config(config) {
            Ok(client) => Box::new(client),
            Err(e) => {
                panic!("azure init config error: {e}");
            }
        },
        "gcs" | "gcp" => match init_gcp_config(config) {
            Ok(client) => Box::new(client),
            Err(e) => {
                panic!("gcp init config error: {e}");
            }
        },
        _ => match init_aws_config(config) {
            Ok(client) => Box::new(client),
            Err(e) => {
                panic!("{provider} init config error: {e:?}");
            }
        },
    }
}

pub async fn test_config() -> Result<(), anyhow::Error> {
    // Test download
    match super::get("", TEST_FILE).await {
        Ok(_) => {
            return Ok(());
        }
        Err(e) => match e {
            object_store::Error::NotFound { .. } => {}
            object_store::Error::PermissionDenied { path: _, source }
                if source.to_string().contains("ListBucket") => {}
            _ => {
                return Err(anyhow::anyhow!("S3 download test failed: {e}"));
            }
        },
    };

    // Test upload
    let data = Bytes::from("Hello, OpenObserve!");
    if let Err(e) = super::put("", TEST_FILE, data).await {
        return Err(anyhow::anyhow!("S3 upload test failed: {e}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use object_store::local::LocalFileSystem;

    use super::*;

    fn make_remote(prefix: &str) -> Remote {
        Remote {
            client: LimitStore::new(
                Box::new(
                    LocalFileSystem::new_with_prefix("/tmp")
                        .expect("LocalFileSystem creation failed"),
                ),
                CONCURRENT_REQUESTS,
            ),
            create_client: None,
            bucket_prefix: prefix.to_string(),
        }
    }

    #[test]
    fn test_name_returns_remote() {
        assert_eq!(Remote::name(), "remote");
    }

    #[test]
    fn test_display_formats_to_storage_for_remote() {
        let r = make_remote("");
        assert_eq!(format!("{r}"), "storage for remote");
    }

    #[test]
    fn test_debug_contains_storage_for_remote() {
        let r = make_remote("");
        let s = format!("{r:?}");
        assert!(s.contains("storage for remote"));
    }

    #[test]
    fn test_format_key_empty_prefix_is_passthrough() {
        let r = make_remote("");
        assert_eq!(
            r.format_key("files/default/logs/foo.parquet"),
            "files/default/logs/foo.parquet"
        );
    }

    #[test]
    fn test_format_key_with_prefix_prepends() {
        let r = make_remote("my-bucket/");
        assert_eq!(
            r.format_key("files/foo.parquet"),
            "my-bucket/files/foo.parquet"
        );
    }

    #[test]
    fn test_format_key_already_has_prefix_no_double_prefix() {
        let r = make_remote("my-bucket/");
        assert_eq!(
            r.format_key("my-bucket/files/foo.parquet"),
            "my-bucket/files/foo.parquet"
        );
    }

    #[derive(Debug, Clone)]
    struct CapturedRequest {
        method: String,
        path: String,
        headers: std::collections::HashMap<String, String>,
    }

    async fn spawn_mock_cos_server(
        responses: Vec<(u16, &'static str, &'static str)>,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<CapturedRequest>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server");
        let addr = listener.local_addr().expect("local addr");
        let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured_bg = captured.clone();
        let queue = std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from(
            responses,
        )));

        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let captured_conn = captured_bg.clone();
                let queue_conn = queue.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(4096);
                    let mut tmp = [0u8; 1024];
                    let header_end = loop {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos;
                        }
                        match socket.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                    let mut lines = head.split("\r\n");
                    let req_line = lines.next().unwrap_or_default();
                    let mut parts = req_line.split_whitespace();
                    let method = parts.next().unwrap_or_default().to_string();
                    let path = parts.next().unwrap_or_default().to_string();
                    let mut headers = std::collections::HashMap::new();
                    for line in lines {
                        if let Some((k, v)) = line.split_once(':') {
                            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                        }
                    }
                    let content_len: usize = headers
                        .get("content-length")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    let total_len = header_end + 4 + content_len;
                    while buf.len() < total_len {
                        match socket.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    buf.drain(..total_len);

                    captured_conn.lock().unwrap().push(CapturedRequest {
                        method,
                        path,
                        headers,
                    });

                    let (status, reason, body) = queue_conn
                        .lock()
                        .unwrap()
                        .pop_front()
                        .unwrap_or((500, "Internal Server Error", "unexpected extra request"));
                    let resp = format!(
                        "HTTP/1.1 {status} {reason}\r\n\
                         Content-Type: application/xml\r\n\
                         Content-Length: {}\r\n\
                         ETag: \"mock-etag\"\r\n\
                         Connection: close\r\n\
                         \r\n\
                         {body}",
                        body.len()
                    );
                    let _ = socket.write_all(resp.as_bytes()).await;
                });
            }
        });

        (format!("http://{addr}"), captured, handle)
    }

    fn mock_storage_config(provider: &str, server_url: String) -> StorageConfig {
        StorageConfig {
            name: "default".to_string(),
            provider: provider.to_string(),
            server_url,
            region_name: "ap-beijing".to_string(),
            access_key: "test-ak".to_string(),
            secret_key: "test-sk".to_string(),
            bucket_name: "example-bucket-1250000000".to_string(),
            bucket_prefix: String::new(),
        }
    }

    #[tokio::test]
    async fn cos_put_create_sends_forbid_overwrite_and_maps_409_without_retry() {
        const COS_409_BODY: &str = "<?xml version='1.0' encoding='utf-8'?>\
            <Error><Code>FileAlreadyExists</Code><Message>File already exists.</Message></Error>";
        let (endpoint, captured, server) = spawn_mock_cos_server(vec![
            (200, "OK", ""),
            (409, "Conflict", COS_409_BODY),
            (200, "OK", ""),
        ])
        .await;

        let remote = Remote::new(mock_storage_config("cos", endpoint));
        let key = Path::from("o2_test/sidecar.vix");

        // 1) PutMode::Create succeeds with x-cos-forbid-overwrite signed in SigV4
        remote
            .put_opts(
                &key,
                Bytes::from_static(b"v1").into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .expect("first create should succeed");

        // 2) PutMode::Create on 409 Conflict immediately returns AlreadyExists without retry
        let err = remote
            .put_opts(
                &key,
                Bytes::from_static(b"v2").into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .expect_err("duplicate create must return AlreadyExists");
        assert!(
            matches!(err, object_store::Error::AlreadyExists { .. }),
            "expected AlreadyExists, got: {err:?}"
        );

        // 3) PutMode::Overwrite must NOT send x-cos-forbid-overwrite
        remote
            .put_opts(
                &key,
                Bytes::from_static(b"v3").into(),
                PutOptions {
                    mode: PutMode::Overwrite,
                    ..Default::default()
                },
            )
            .await
            .expect("overwrite should succeed");

        server.abort();

        let reqs = captured.lock().unwrap().clone();
        // Exactly 3 requests total: guards against object_store >= 0.14.3 adding
        // `.retry_on_conflict(true)` on PutMode::Create and retrying 409 Conflict.
        assert_eq!(reqs.len(), 3, "409 Conflict must not be retried: {reqs:?}");

        // Virtual-hosted style must be forced for COS (no /<bucket>/ prefix in path)
        for req in &reqs {
            assert_eq!(req.method, "PUT");
            assert_eq!(req.path, "/o2_test/sidecar.vix");
        }

        for create_req in [&reqs[0], &reqs[1]] {
            assert_eq!(
                create_req
                    .headers
                    .get(COS_FORBID_OVERWRITE_HEADER)
                    .map(String::as_str),
                Some("true")
            );
            let auth = create_req
                .headers
                .get("authorization")
                .expect("SigV4 authorization header");
            assert!(
                auth.contains(COS_FORBID_OVERWRITE_HEADER),
                "x-cos-forbid-overwrite must be included in SigV4 SignedHeaders: {auth}"
            );
        }

        assert!(
            !reqs[2].headers.contains_key(COS_FORBID_OVERWRITE_HEADER),
            "PutMode::Overwrite must not carry x-cos-forbid-overwrite"
        );
    }

    #[tokio::test]
    async fn non_cos_put_create_does_not_send_forbid_overwrite() {
        let (endpoint, captured, server) = spawn_mock_cos_server(vec![(200, "OK", "")]).await;
        let remote = Remote::new(mock_storage_config("aws", endpoint));
        let key = Path::from("o2_test/non_cos.vix");

        remote
            .put_opts(
                &key,
                Bytes::from_static(b"data").into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .expect("non-cos create should succeed");

        server.abort();

        let reqs = captured.lock().unwrap().clone();
        assert_eq!(reqs.len(), 1);
        assert!(!reqs[0].headers.contains_key(COS_FORBID_OVERWRITE_HEADER));
        assert_eq!(
            reqs[0].headers.get("if-none-match").map(String::as_str),
            Some("*")
        );
    }

    #[tokio::test]
    async fn build_signer_normalizes_cos_endpoint_to_virtual_hosted() {
        let signer = build_signer(mock_storage_config(
            "cos",
            "https://cos.ap-beijing.myqcloud.com/".to_string(),
        ))
        .expect("build COS signer");
        let url = signer
            .signed_url(
                reqwest::Method::GET,
                &Path::from("files/test.parquet"),
                Duration::from_secs(60),
            )
            .await
            .expect("sign COS url");
        assert_eq!(
            url.host_str(),
            Some("example-bucket-1250000000.cos.ap-beijing.myqcloud.com")
        );
        assert_eq!(url.path(), "/files/test.parquet");
    }
}

#[cfg(test)]
mod download_io_metrics_tests {
    use object_store::{GetRange, ObjectStoreExt, memory::InMemory};

    use super::*;

    #[tokio::test]
    async fn range_generation_head_does_not_count_object_body_bytes() {
        // Construct Remote around memory directly. Never initialize an S3 client.
        let remote = Remote {
            client: LimitStore::new(Box::new(InMemory::new()), 8),
            create_client: None,
            bucket_prefix: String::new(),
        };
        let org = format!("download-head-test-{}", config::ider::generate());
        let key = Path::from(format!("files/{org}/logs/test/object"));
        remote
            .put(&key, Bytes::from_static(b"0123456789").into())
            .await
            .unwrap();
        let bytes = metrics::STORAGE_READ_BYTES.with_label_values(&[
            org.as_str(),
            "logs",
            "get_opts",
            "remote",
        ]);
        remote
            .get_opts(
                &key,
                GetOptions {
                    head: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(bytes.get(), 0);
        let response = remote
            .get_opts(
                &key,
                GetOptions {
                    range: Some(GetRange::Bounded(2..7)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(response.bytes().await.unwrap(), b"23456".as_slice());
        assert_eq!(bytes.get(), 5);
    }

    #[test]
    fn aws_client_options_separates_pool_idle_timeout_from_h2_keepalive() {
        use object_store::ClientConfigKey;

        let mut s3 = config::S3::default();
        s3.connect_timeout = 10;
        s3.request_timeout = 60;
        s3.keepalive_timeout = 20;
        s3.pool_idle_timeout = 0;
        s3.read_timeout = 15;
        s3.max_idle_per_host = 128;

        let opts = build_aws_client_options(&s3);
        assert_eq!(
            opts.get_config_value(&ClientConfigKey::PoolIdleTimeout),
            None,
            "pool_idle_timeout=0 must leave reqwest default (90s) untouched even when keepalive_timeout=20"
        );
        assert_eq!(
            opts.get_config_value(&ClientConfigKey::ReadTimeout)
                .as_deref(),
            Some("15s")
        );
        assert_eq!(
            opts.get_config_value(&ClientConfigKey::PoolMaxIdlePerHost)
                .as_deref(),
            Some("128")
        );
        assert_eq!(
            opts.get_config_value(&ClientConfigKey::RandomizeAddresses)
                .as_deref(),
            Some("true"),
            "object_store DNS IP shuffling must stay enabled"
        );
        assert_eq!(
            opts.get_config_value(&ClientConfigKey::Http2KeepAliveTimeout),
            None,
            "HTTP/2 keepalive must not be set on HTTP/1.1 default clients"
        );

        s3.pool_idle_timeout = 20;
        let idle_opts = build_aws_client_options(&s3);
        assert_eq!(
            idle_opts
                .get_config_value(&ClientConfigKey::PoolIdleTimeout)
                .as_deref(),
            Some("20s"),
            "explicit pool_idle_timeout must configure PoolIdleTimeout"
        );

        s3.feature_http2_only = true;
        let h2_opts = build_aws_client_options(&s3);
        assert_eq!(
            h2_opts
                .get_config_value(&ClientConfigKey::Http2KeepAliveInterval)
                .as_deref(),
            Some("20s")
        );
        assert_eq!(
            h2_opts
                .get_config_value(&ClientConfigKey::Http2KeepAliveTimeout)
                .as_deref(),
            Some("20s")
        );
    }
}
