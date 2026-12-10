// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

use std::sync::atomic::AtomicBool;

use datafusion::{
    datasource::{
        listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl},
        object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry},
    },
    execution::{runtime_env::RuntimeEnvBuilder, session_state::SessionStateBuilder},
    physical_plan::{collect, filter::FilterExec},
    prelude::{SessionConfig, SessionContext},
};
use futures::{TryStreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetResult, ListResult, MultipartUpload, ObjectStoreExt, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, memory::InMemory, path::Path,
};
use vortex_index::{VixWriter, VixWriterOptions};

use super::{
    late_source::{LateSourceDecision, StreamingReason},
    *,
};

#[derive(Debug, Default)]
struct MeasuredStore {
    inner: InMemory,
    bytes: Arc<AtomicUsize>,
    full_reads: AtomicUsize,
    fail: AtomicBool,
}
impl fmt::Display for MeasuredStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MeasuredStore")
    }
}
#[async_trait]
impl ObjectStore for MeasuredStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if self.fail.load(Ordering::Relaxed) && !options.head {
            return Err(object_store::Error::Generic {
                store: "MeasuredStore",
                source: "injected range failure".into(),
            });
        }
        let head = options.head;
        let full = options.range.is_none() && !head;
        let mut result = self.inner.get_opts(path, options).await?;
        if !head {
            let object_store::GetResultPayload::Stream(stream) = result.payload else {
                unreachable!("InMemory always returns a stream")
            };
            let bytes = Arc::clone(&self.bytes);
            result.payload = object_store::GetResultPayload::Stream(
                stream
                    .inspect_ok(move |chunk| {
                        bytes.fetch_add(chunk.len(), Ordering::Relaxed);
                    })
                    .boxed(),
            );
            self.full_reads
                .fetch_add(usize::from(full), Ordering::Relaxed);
        }
        Ok(result)
    }
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn fixture(complete: bool) -> (bytes::Bytes, SchemaRef) {
    fixture_order(complete, false)
}

fn fixture_order(complete: bool, concat: bool) -> (bytes::Bytes, SchemaRef) {
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("message", DataType::Utf8, true),
    ]));
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            columns_complete: complete,
            docs_chunk_bytes: 64 * 1024,
            row_group_size: 500,
            concat_row_order: concat,
            ..Default::default()
        },
        false,
    );
    let mut state = 42u64;
    for base in (0..10_000).step_by(500) {
        let mut timestamps = Vec::new();
        let mut bodies = Vec::new();
        let mut messages = Vec::new();
        let mut sources = Vec::new();
        for row in base..base + 500 {
            let body = match row {
                0 => Some("aaa"),
                123 => Some("ENOSPC needle"),
                9999 => Some("zzz"),
                n if n % 1000 == 123 => Some("ENOSPC needle"),
                n if n % 997 == 0 => None,
                _ => Some("ordinary"),
            };
            let message = (row == 321).then_some("ENOSPC second");
            let padding: String = (0..512)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (b'a' + (state % 26) as u8) as char
                })
                .collect();
            let timestamp = if concat {
                10_000 - ((row + 5000) % 10_000)
            } else {
                10_000 - row
            };
            timestamps.push(timestamp);
            bodies.push(body);
            messages.push(message);
            sources.push(serde_json::json!({"_timestamp": timestamp, "body": body,
                "message": message, "padding": padding, "ghost": if complete { None } else { Some("hidden") }}).to_string());
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(timestamps)),
                Arc::new(StringArray::from(bodies)),
                Arc::new(StringArray::from(messages)),
            ],
        )
        .unwrap();
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .unwrap();
    }
    let mut fields = schema.fields().to_vec();
    fields.push(Arc::new(Field::new(SOURCE_COL_NAME, DataType::Utf8, true)));
    fields.push(Arc::new(Field::new("ghost", DataType::Utf8, true)));
    (
        bytes::Bytes::from(writer.finish().unwrap().0),
        Arc::new(Schema::new(fields)),
    )
}

fn equal_body(needle: &str) -> ColumnBound {
    ColumnBound {
        column: "body".into(),
        min: Some((BoundValue::Str(needle.into()), true)),
        max: Some((BoundValue::Str(needle.into()), true)),
    }
}

async fn scan_equality(
    data: bytes::Bytes,
    schema: SchemaRef,
    needle: &str,
    enabled: bool,
) -> (Vec<RecordBatch>, usize, usize) {
    let store = Arc::new(MeasuredStore::default());
    let path = Path::from("data/selective.vix");
    store.put(&path, data.into()).await.unwrap();
    let meta = store.head(&path).await.unwrap();
    let opener = VixCoreOpener {
        column_bounds: vec![equal_body(needle)],
        null_rejected_columns: vec![],
        str_predicates: vec![],
        late_source_predicate: None,
        selective_source_range_prepass: enabled,
        emit_ts_desc: false,
        batch_size: 1024,
        object_store: store.clone(),
        projected_schema: schema,
        timestamp_filter: None,
        memory_pool: None,
        conversion_width: None,
        metrics: ExecutionPlanMetricsSet::new(),
        partition: 0,
    };
    let mut file = PartitionedFile::new(path.to_string(), meta.size);
    file.object_meta = meta;
    let batches: Vec<RecordBatch> = opener
        .open(file)
        .unwrap()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    // The unchanged FilterExec must still run when the native prepass is broad.
    let batches = batches
        .into_iter()
        .map(|batch| {
            let body = batch
                .column_by_name("body")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let mask =
                arrow::array::BooleanArray::from_iter(body.iter().map(|v| v.map(|v| v == needle)));
            arrow::compute::filter_record_batch(&batch, &mask).unwrap()
        })
        .collect();
    (
        batches,
        store.bytes.load(Ordering::Relaxed),
        store.full_reads.load(Ordering::Relaxed),
    )
}

fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                (0..batch.num_columns())
                    .map(|column| {
                        arrow::util::display::array_value_to_string(
                            batch.column(column).as_ref(),
                            row,
                        )
                        .unwrap()
                    })
                    .collect::<Vec<_>>()
                    .join(" | "),
            );
        }
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn selective_source_range_zero_sparse_and_broad_match_legacy() {
    let (data, schema) = fixture(true);
    for needle in ["missing", "aaa", "ENOSPC needle", "ordinary"] {
        let (old, old_bytes, old_full) =
            scan_equality(data.clone(), schema.clone(), needle, false).await;
        let (new, new_bytes, new_full) =
            scan_equality(data.clone(), schema.clone(), needle, true).await;
        assert_eq!(rows(&old), rows(&new), "needle={needle}");
        assert_eq!(old_full, 1);
        assert_eq!(new_full, 0);
        if needle == "missing" {
            assert!(rows(&new).is_empty());
            assert!(
                new_bytes * 4 < old_bytes,
                "old={old_bytes}, new={new_bytes}"
            );
        }
        println!(
            "selective-source needle={needle:?} old_bytes={old_bytes} ranged_bytes={new_bytes}"
        );
    }
}

async fn context(data: bytes::Bytes, schema: SchemaRef) -> (SessionContext, Arc<MeasuredStore>) {
    context_order(data, schema, false).await
}

async fn context_order(
    data: bytes::Bytes,
    schema: SchemaRef,
    ordered: bool,
) -> (SessionContext, Arc<MeasuredStore>) {
    context_pool(data, schema, ordered, None).await
}

async fn context_pool(
    data: bytes::Bytes,
    schema: SchemaRef,
    ordered: bool,
    pool: Option<Arc<dyn MemoryPool>>,
) -> (SessionContext, Arc<MeasuredStore>) {
    let store = Arc::new(MeasuredStore::default());
    store
        .put(&Path::from("data/test.vix"), data.into())
        .await
        .unwrap();
    let registry = DefaultObjectStoreRegistry::new();
    registry.register_store(&url::Url::parse("test:///").unwrap(), store.clone());
    let mut runtime = RuntimeEnvBuilder::new().with_object_store_registry(Arc::new(registry));
    if let Some(pool) = pool {
        runtime = runtime.with_memory_pool(pool);
    }
    let runtime = runtime.build().unwrap();
    let state = SessionStateBuilder::new()
        .with_config(
            SessionConfig::new()
                .with_target_partitions(1)
                .with_collect_statistics(false),
        )
        .with_runtime_env(Arc::new(runtime))
        .with_default_features()
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.register_udf(crate::datafusion::udf::str_match_udf::STR_MATCH_UDF.clone());
    ctx.register_udf(crate::datafusion::udf::str_match_udf::STR_MATCH_IGNORE_CASE_UDF.clone());
    let mut options = ListingOptions::new(Arc::new(
        VixCoreFormat::new(None).with_ordered_output(ordered),
    ));
    if ordered {
        options = options.with_file_sort_order(vec![vec![
            datafusion::prelude::col(TIMESTAMP_COL_NAME).sort(false, false),
        ]]);
    }
    let table = ListingTableConfig::new(ListingTableUrl::parse("test:///data/").unwrap())
        .with_listing_options(options)
        .with_schema(schema);
    ctx.register_table("t", Arc::new(ListingTable::try_new(table).unwrap()))
        .unwrap();
    (ctx, store)
}

async fn run(ctx: &SessionContext, sql: &str, enabled: bool) -> Vec<RecordBatch> {
    run_switches(ctx, sql, enabled, enabled).await
}

async fn run_switches(
    ctx: &SessionContext,
    sql: &str,
    ranged: bool,
    late: bool,
) -> Vec<RecordBatch> {
    try_run(ctx, sql, ranged, late).await.unwrap().0
}

/// The `vix_late_source_*` counters of an executed plan, by name.
type LateMetrics = std::collections::BTreeMap<String, usize>;

fn late_metrics(plan: &Arc<dyn ExecutionPlan>) -> LateMetrics {
    let mut found = LateMetrics::new();
    let mut nodes = vec![Arc::clone(plan)];
    while let Some(node) = nodes.pop() {
        for metric in node.metrics().iter().flat_map(|metrics| metrics.iter()) {
            let name = metric.value().name();
            if name.starts_with("vix_late_source_") {
                *found.entry(name.to_string()).or_default() += metric.value().as_usize();
            }
        }
        nodes.extend(node.children().into_iter().cloned());
    }
    found
}

async fn try_run(
    ctx: &SessionContext,
    sql: &str,
    ranged: bool,
    late: bool,
) -> Result<(Vec<RecordBatch>, LateMetrics)> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let plan = inject_vix_scan_pruning_with_late_source(plan, late).unwrap();
    let plan = plan
        .transform_down(|node| {
            if let Some(exec) = node.downcast_ref::<DataSourceExec>()
                && let Some(conf) = exec.data_source().downcast_ref::<FileScanConfig>()
            {
                let source: &dyn std::any::Any = conf.file_source.as_ref();
                if let Some(source) = source.downcast_ref::<VixCoreSource>() {
                    let mut source = source.clone();
                    source.selective_source_range_prepass = ranged;
                    let mut conf = conf.clone();
                    conf.file_source = Arc::new(source);
                    return Ok(Transformed::yes(DataSourceExec::from_data_source(conf)));
                }
            }
            Ok(Transformed::no(node))
        })
        .unwrap()
        .data;
    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    Ok((batches, late_metrics(&plan)))
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_sql_null_missing_in_order_limit_and_fulltext() {
    let (data, schema) = fixture(true);
    let (ctx, store) = context(data, schema).await;
    for condition in [
        "body = 'ENOSPC needle'",
        "body = 'ordinary'",
        "body LIKE '%missing%'",
        "body LIKE '%ENOSPC%' OR message LIKE '%ENOSPC%'",
        "body IN ('ENOSPC needle', 'aaa')",
        "body IS NULL",
        "ghost IS NULL",
        "ghost = 'hidden'",
        "body LIKE '%ordinary%'",
        "body NOT IN ('ordinary', NULL)",
        "body IS NULL OR message LIKE '%second%'",
    ] {
        for order in ["ASC", "DESC"] {
            let sql = format!(
                "SELECT _timestamp, _source FROM t WHERE {condition} ORDER BY _timestamp {order} LIMIT 7 OFFSET 1"
            );
            let old = run(&ctx, &sql, false).await;
            for (ranged, late) in [(true, false), (false, true), (true, true)] {
                let new = run_switches(&ctx, &sql, ranged, late).await;
                assert_eq!(
                    rows(&old),
                    rows(&new),
                    "ranged={ranged}, late={late}: {sql}"
                );
            }
        }
    }
    let sql = "SELECT _timestamp, _source FROM t WHERE body LIKE '%missing%'";
    store.bytes.store(0, Ordering::Relaxed);
    let old = run(&ctx, sql, false).await;
    let old_bytes = store.bytes.swap(0, Ordering::Relaxed);
    let new = run(&ctx, sql, true).await;
    let new_bytes = store.bytes.load(Ordering::Relaxed);
    assert_eq!(rows(&old), rows(&new));
    assert!(
        new_bytes * 4 < old_bytes,
        "old={old_bytes}, new={new_bytes}"
    );
    println!("late-source zero-match old_bytes={old_bytes} new_bytes={new_bytes}");
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_match_all_reconstruction_and_legacy_missing_column() {
    let (data, schema) = fixture(false);
    let schema = fulltext_schema(&schema);
    let (ctx, _) = context(data, schema.clone()).await;
    let sql =
        "SELECT _timestamp, _source FROM t WHERE ghost = 'hidden' ORDER BY _timestamp DESC LIMIT 3";
    assert_eq!(
        rows(&run(&ctx, sql, false).await),
        rows(&run(&ctx, sql, true).await)
    );
    let plan = ctx
        .sql("SELECT * FROM t")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let expr = crate::index::Condition::MatchAll("ENOSPC".into())
        .to_physical_expr(&plan.schema(), &["body".into(), "message".into()])
        .unwrap();
    let plan: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(expr, plan).unwrap());
    let old = collect(
        inject_vix_scan_pruning_with_late_source(plan.clone(), false).unwrap(),
        ctx.task_ctx(),
    )
    .await
    .unwrap();
    let new = collect(
        inject_vix_scan_pruning_with_late_source(plan, true).unwrap(),
        ctx.task_ctx(),
    )
    .await
    .unwrap();
    assert_eq!(rows(&old), rows(&new));
    assert_eq!(rows(&new).len(), 11);
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_read_error_is_not_an_empty_result() {
    let (data, schema) = fixture(true);
    let (ctx, store) = context(data, schema).await;
    let plan = ctx
        .sql("SELECT _source FROM t WHERE body LIKE '%missing%'")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let plan = inject_vix_scan_pruning_with_late_source(plan, true).unwrap();
    store.fail.store(true, Ordering::Relaxed);
    let error = collect(plan, ctx.task_ctx()).await.unwrap_err();
    assert!(
        error.to_string().contains("injected range failure"),
        "{error}"
    );
}

#[test]
fn late_source_cancellation_is_propagated() {
    struct Cancelled;
    impl vortex_index::VixReadOperation for Cancelled {
        fn is_cancelled(&self) -> bool {
            true
        }
    }
    let (data, schema) = fixture(true);
    let docs = VixDocs::open(data).unwrap();
    let expr: Arc<dyn PhysicalExpr> = Arc::new(
        datafusion::physical_plan::expressions::IsNullExpr::new(Arc::new(Column::new("body", 1))),
    );
    let predicate = LateSourcePredicate::try_new(&expr, &schema)
        .unwrap()
        .unwrap();
    let error =
        vortex_index::with_read_operation(Arc::new(Cancelled), || predicate.select(&docs, None))
            .unwrap_err();
    assert!(error.chain().any(|cause| matches!(
        cause.downcast_ref::<vortex_index::VixError>(),
        Some(vortex_index::VixError::Cancelled)
    )));
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_dropped_consumer_releases_reservation() {
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    let (data, schema) = fixture(true);
    let store = Arc::new(MeasuredStore::default());
    let path = Path::from("data/cancel.vix");
    store.put(&path, data.into()).await.unwrap();
    let meta = store.head(&path).await.unwrap();
    let expr: Arc<dyn PhysicalExpr> = Arc::new(
        datafusion::physical_plan::expressions::IsNullExpr::new(Arc::new(Column::new("body", 1))),
    );
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256 * 1024 * 1024));
    let opener = VixCoreOpener {
        column_bounds: vec![],
        null_rejected_columns: vec![],
        str_predicates: vec![],
        late_source_predicate: LateSourcePredicate::try_new(&expr, &schema).unwrap(),
        selective_source_range_prepass: false,
        emit_ts_desc: false,
        batch_size: 1,
        object_store: store,
        projected_schema: schema,
        timestamp_filter: None,
        memory_pool: Some(pool.clone()),
        conversion_width: None,
        metrics: ExecutionPlanMetricsSet::new(),
        partition: 0,
    };
    let mut file = PartitionedFile::new(path.to_string(), meta.size);
    file.object_meta = meta;
    let mut stream = opener.open(file).unwrap().await.unwrap();
    assert!(stream.try_next().await.unwrap().is_some());
    // Ten rows match: both copies of their selection stay reserved while
    // the scan runs, next to whatever the scan itself holds.
    assert!(pool.reserved() >= late_source::selection_bytes(10, 10_000));
    drop(stream);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while pool.reserved() != 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelled prepass must release its pool reservation");
}

#[test]
fn late_source_budget_and_source_dependency_fall_back() {
    let (data, schema) = fixture(true);
    let schema = fulltext_schema(&schema);
    let docs = VixDocs::open(data).unwrap();
    let expr = crate::index::Condition::MatchAll("ordinary".into())
        .to_physical_expr(&schema, &["body".into()])
        .unwrap();
    let predicate = LateSourcePredicate::try_new(&expr, &schema)
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            predicate.select(&docs, None).unwrap(),
            LateSourceDecision::Streaming(StreamingReason::Broad)
        ),
        "broad matches must discard the partial selection"
    );
    let source_expr: Arc<dyn PhysicalExpr> = Arc::new(
        datafusion::physical_plan::expressions::IsNullExpr::new(Arc::new(Column::new(
            SOURCE_COL_NAME,
            schema.index_of(SOURCE_COL_NAME).unwrap(),
        ))),
    );
    assert!(
        LateSourcePredicate::try_new(&source_expr, &schema)
            .unwrap()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_concat_merge_matches_full_sort_and_avoids_source_reads() {
    let (data, schema) = fixture_order(true, true);
    let docs = VixDocs::open(data.clone()).unwrap();
    assert!(!docs.row_order().is_ts_desc());
    let (baseline, _) = context(data.clone(), schema.clone()).await;
    let (ordered, store) = context_order(data, schema, true).await;
    for condition in [
        "body = 'ENOSPC needle'",
        "body LIKE '%ENOSPC%'",
        "body LIKE '%ordinary%'",
    ] {
        for suffix in [
            "ORDER BY _timestamp DESC",
            "ORDER BY _timestamp DESC LIMIT 7 OFFSET 2",
            "ORDER BY _timestamp ASC LIMIT 3 OFFSET 1",
        ] {
            let sql = format!("SELECT _timestamp, _source FROM t WHERE {condition} {suffix}");
            let expected = rows(&run(&baseline, &sql, false).await);
            assert!(!expected.is_empty(), "fixture must exercise {sql}");
            for enabled in [false, true] {
                assert_eq!(
                    expected,
                    rows(&run(&ordered, &sql, enabled).await),
                    "enabled={enabled}: {sql}"
                );
            }
        }
    }
    // Equality normally skips the generic prepass. The concat merge does not
    // run the native equality pass, so it must retain the generic one.
    let sql = "SELECT _timestamp, _source FROM t WHERE body = 'missing' ORDER BY _timestamp DESC";
    store.bytes.store(0, Ordering::Relaxed);
    let old = run(&ordered, sql, false).await;
    let old_bytes = store.bytes.swap(0, Ordering::Relaxed);
    let new = run(&ordered, sql, true).await;
    let new_bytes = store.bytes.load(Ordering::Relaxed);
    assert_eq!(rows(&old), rows(&new));
    assert!(
        new_bytes * 4 < old_bytes,
        "old={old_bytes}, new={new_bytes}"
    );
    println!("late-source concat zero-match old_bytes={old_bytes} new_bytes={new_bytes}");
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_type_change_preserves_cast_and_query_results() {
    let physical = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("body", DataType::Int64, true),
    ]));
    let mut writer = VixWriter::new(
        &physical,
        VixWriterOptions {
            columns_complete: true,
            ..Default::default()
        },
        false,
    );
    let batch = RecordBatch::try_new(
        physical,
        vec![
            Arc::new(Int64Array::from_iter_values((1..=1000).rev())),
            Arc::new(Int64Array::from_iter_values(
                (0..1000).map(|row| if row == 123 { 123 } else { 0 }),
            )),
        ],
    )
    .unwrap();
    writer
        .push_batch_with_source(
            &batch,
            &StringArray::from_iter_values((0..1000).map(|row| format!("{{\"row\":{row}}}"))),
            None,
        )
        .unwrap();
    let data = bytes::Bytes::from(writer.finish().unwrap().0);
    let logical = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new(SOURCE_COL_NAME, DataType::Utf8, true),
    ]));
    let expr: Arc<dyn PhysicalExpr> = Arc::new(
        datafusion::physical_plan::expressions::IsNullExpr::new(Arc::new(Column::new("body", 1))),
    );
    let predicate = LateSourcePredicate::try_new(&expr, &logical)
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            predicate
                .select(&VixDocs::open(data.clone()).unwrap(), None)
                .unwrap(),
            LateSourceDecision::Streaming(StreamingReason::TypeChange)
        ),
        "stored numeric -> registry string must retain the legacy cast path"
    );
    let (ctx, _) = context(data, logical).await;
    let sql = "SELECT _timestamp, body, _source FROM t WHERE body LIKE '%123%' ORDER BY _timestamp DESC LIMIT 2";
    let old = rows(&run(&ctx, sql, false).await);
    assert_eq!(old.len(), 1);
    assert_eq!(old, rows(&run(&ctx, sql, true).await));
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_admission_failure_releases_memory_before_io() {
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    let (data, schema) = fixture(true);
    let store = Arc::new(MeasuredStore::default());
    let path = Path::from("data/admission.vix");
    store.put(&path, data.into()).await.unwrap();
    let meta = store.head(&path).await.unwrap();
    let expr: Arc<dyn PhysicalExpr> = Arc::new(
        datafusion::physical_plan::expressions::IsNullExpr::new(Arc::new(Column::new("body", 1))),
    );
    for enabled in [false, true] {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
        let opener = VixCoreOpener {
            column_bounds: vec![equal_body("missing")],
            null_rejected_columns: vec![],
            str_predicates: vec![],
            late_source_predicate: if enabled {
                LateSourcePredicate::try_new(&expr, &schema).unwrap()
            } else {
                None
            },
            selective_source_range_prepass: enabled,
            emit_ts_desc: false,
            batch_size: 1,
            object_store: store.clone(),
            projected_schema: schema.clone(),
            timestamp_filter: None,
            memory_pool: Some(pool.clone()),
            conversion_width: None,
            metrics: ExecutionPlanMetricsSet::new(),
            partition: 0,
        };
        let mut file = PartitionedFile::new(path.to_string(), meta.size);
        file.object_meta = meta.clone();
        // The whole-object read is refused at open. The ranged read admits
        // nothing up front and is refused at its first payload.
        let result = match opener.open(file).unwrap().await {
            Ok(stream) => stream.try_collect::<Vec<_>>().await.map(|_| ()),
            Err(error) => Err(error),
        };
        assert!(
            matches!(result, Err(DataFusionError::ResourcesExhausted(_))),
            "enabled={enabled}: {result:?}"
        );
        wait_released(&pool).await;
        assert_eq!(store.bytes.load(Ordering::Relaxed), 0, "enabled={enabled}");
    }
}

#[test]
fn late_source_sparse_selection_and_expression_budget() {
    let (data, schema) = fixture(true);
    let schema = fulltext_schema(&schema);
    let expr = crate::index::Condition::MatchAll("ENOSPC".into())
        .to_physical_expr(&schema, &["body".into(), "message".into()])
        .unwrap();
    let predicate = LateSourcePredicate::try_new(&expr, &schema)
        .unwrap()
        .unwrap();
    let selected = selected_rows(
        predicate
            .select(&VixDocs::open(data).unwrap(), None)
            .unwrap(),
    );
    assert_eq!(selected.matched(), 11);
    assert!(
        selected.iter().any(|row| row > 8192),
        "selection must preserve row offsets across windows"
    );
    let mut oversized: Arc<dyn PhysicalExpr> = Arc::new(
        datafusion::physical_plan::expressions::IsNullExpr::new(Arc::new(Column::new("body", 1))),
    );
    for _ in 0..super::late_source::MAX_EXPRESSION_NODES {
        oversized = Arc::new(datafusion::physical_plan::expressions::NotExpr::new(
            oversized,
        ));
    }
    assert!(
        LateSourcePredicate::try_new(&oversized, &schema)
            .unwrap()
            .is_none()
    );
}

fn fulltext_schema(schema: &Schema) -> SchemaRef {
    // Condition::MatchAll constructs Utf8View literals, as in production plans.
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| {
                if matches!(field.name().as_str(), "body" | "message") {
                    Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8View))
                } else {
                    field.clone()
                }
            })
            .collect::<Vec<_>>(),
    ))
}

fn selected_rows(decision: LateSourceDecision) -> RowIdBitmap {
    match decision {
        LateSourceDecision::Selected(selection) => selection.rows.clone(),
        LateSourceDecision::Streaming(reason) => panic!("expected a selection, got {reason:?}"),
    }
}

async fn wait_released(pool: &Arc<dyn MemoryPool>) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while pool.reserved() != 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the scan must release its pool reservation");
}

/// Counts admissions, records the largest reservation and can refuse one
/// admission by its ordinal.
#[derive(Debug)]
struct ProbePool {
    inner: datafusion::execution::memory_pool::GreedyMemoryPool,
    admissions: AtomicUsize,
    refuse: AtomicUsize,
    peak: AtomicUsize,
}

impl ProbePool {
    fn new(refuse: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: datafusion::execution::memory_pool::GreedyMemoryPool::new(1 << 40),
            admissions: AtomicUsize::new(0),
            refuse: AtomicUsize::new(refuse),
            peak: AtomicUsize::new(0),
        })
    }
}

impl fmt::Display for ProbePool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ProbePool")
    }
}

impl MemoryPool for ProbePool {
    fn name(&self) -> &str {
        "ProbePool"
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.peak
            .fetch_max(self.inner.reserved(), Ordering::Relaxed);
    }
    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let admission = self.admissions.fetch_add(1, Ordering::Relaxed) + 1;
        if admission == self.refuse.load(Ordering::Relaxed) {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "probe pool refused admission {admission} of {additional} bytes"
            )));
        }
        self.inner.try_grow(reservation, additional)?;
        self.peak
            .fetch_max(self.inner.reserved(), Ordering::Relaxed);
        Ok(())
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
}

/// A scan operation charging `pool`, with its live-owned counter.
fn pass_operation(pool: &Arc<dyn MemoryPool>) -> (Arc<CoreScanOperation>, Arc<AtomicUsize>) {
    let reservation = Arc::new(parking_lot::Mutex::new(Some(
        MemoryConsumer::new("late").register(pool),
    )));
    let metrics = ExecutionPlanMetricsSet::new();
    let live = Arc::new(AtomicUsize::new(0));
    let io_stats = Arc::new(FetchStats::for_source(
        metrics.clone(),
        0,
        "late".to_string(),
    ));
    let operation = Arc::new(CoreScanOperation {
        io: ReadOperation::new(io_stats, None),
        reservation: Arc::clone(&reservation),
        _workspace: Arc::new(FileWorkspace {
            reservation: Arc::clone(&reservation),
            live: Arc::clone(&live),
        }),
        reader_high_water: parking_lot::Mutex::new(0),
        options: parking_lot::Mutex::new(vortex_index::NativeScanOptions::default()),
        downstream_wait_ns: MetricBuilder::new(&metrics).counter("wait", 0),
        live_owned_bytes: Arc::clone(&live),
        peak_owned_bytes: AtomicUsize::new(0),
        peak_reserved_bytes: MetricBuilder::new(&metrics).counter("peak", 0),
        metrics,
        partition: 0,
        location: "late".to_string(),
    });
    (operation, live)
}

/// Run the pass as the opener does: reader charges reach the same pool.
fn select_charged(
    predicate: &LateSourcePredicate,
    docs: &VixDocs,
    operation: &Arc<CoreScanOperation>,
) -> anyhow::Result<LateSourceDecision> {
    vortex_index::with_read_operation(operation.clone(), || {
        predicate.select(docs, Some(operation.as_ref()))
    })
}

fn body_is_null(schema: &Schema) -> LateSourcePredicate {
    let expr: Arc<dyn PhysicalExpr> = Arc::new(
        datafusion::physical_plan::expressions::IsNullExpr::new(Arc::new(Column::new("body", 1))),
    );
    LateSourcePredicate::try_new(&expr, schema)
        .unwrap()
        .unwrap()
}

#[test]
fn late_source_gives_up_above_two_percent_or_the_match_cap() {
    use datafusion::{logical_expr::Operator, physical_plan::expressions::BinaryExpr};
    let (data, schema) = fixture(true);
    let docs = VixDocs::open(data).unwrap();
    // Timestamps count down from 10,000, so `_timestamp <= n` matches the
    // last n rows. 2 percent of 10,000 rows is 200 matches.
    let at_most = |limit: i64| {
        let expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new(TIMESTAMP_COL_NAME, 0)),
            Operator::LtEq,
            Arc::new(Literal::new(ScalarValue::Int64(Some(limit)))),
        ));
        LateSourcePredicate::try_new(&expr, &schema)
            .unwrap()
            .unwrap()
    };
    let exact = selected_rows(at_most(200).select(&docs, None).unwrap());
    assert_eq!(
        exact.iter().collect::<Vec<_>>(),
        (9800..10_000).collect::<Vec<u32>>()
    );
    assert!(matches!(
        at_most(201).select(&docs, None).unwrap(),
        LateSourceDecision::Streaming(StreamingReason::Broad)
    ));
    // The absolute cap applies below the 2 percent budget. Ten bodies are NULL.
    let nulls = body_is_null(&schema);
    assert_eq!(
        selected_rows(nulls.select_capped(&docs, None, 10).unwrap()).matched(),
        10
    );
    assert!(matches!(
        nulls.select_capped(&docs, None, 9).unwrap(),
        LateSourceDecision::Streaming(StreamingReason::Broad)
    ));
    assert!(selected_rows(at_most(0).select(&docs, None).unwrap()).is_empty());
}

#[test]
fn late_source_refused_reservation_ends_the_pass_without_a_leak() {
    let (data, schema) = fixture(true);
    let docs = VixDocs::open(data).unwrap();
    let predicate = body_is_null(&schema);

    let probe = ProbePool::new(0);
    let pool: Arc<dyn MemoryPool> = probe.clone();
    let (operation, live) = pass_operation(&pool);
    let LateSourceDecision::Selected(selection) =
        select_charged(&predicate, &docs, &operation).unwrap()
    else {
        panic!("ten of 10,000 rows must be selected")
    };
    assert_eq!(selection.rows.matched(), 10);
    // After the pass only the selection stays charged, and the pool saw at
    // least what the pass reports as its own peak.
    assert_eq!(
        live.load(Ordering::Relaxed),
        late_source::selection_bytes(10, 10_000)
    );
    assert!(selection.peak_reserved > late_source::selection_bytes(10, 10_000));
    assert!(probe.peak.load(Ordering::Relaxed) >= selection.peak_reserved);
    let admissions = probe.admissions.load(Ordering::Relaxed);
    drop(selection);
    assert_eq!(live.load(Ordering::Relaxed), 0);
    drop(operation);
    assert_eq!(pool.reserved(), 0);

    // Refuse every admission of the pass in turn: its own (match vector,
    // window, selection) and the reader's.
    let mut refused = 0;
    for refuse in 1..=admissions {
        let probe = ProbePool::new(refuse);
        let pool: Arc<dyn MemoryPool> = probe.clone();
        let (operation, live) = pass_operation(&pool);
        let decision = select_charged(&predicate, &docs, &operation).unwrap();
        if probe.admissions.load(Ordering::Relaxed) >= refuse {
            refused += 1;
            assert!(
                matches!(
                    decision,
                    LateSourceDecision::Streaming(StreamingReason::MemoryRefused)
                ),
                "admission {refuse}: {decision:?}"
            );
        } else {
            assert_eq!(selected_rows(decision).matched(), 10, "admission {refuse}");
        }
        assert_eq!(live.load(Ordering::Relaxed), 0, "admission {refuse}");
        drop(operation);
        assert_eq!(pool.reserved(), 0, "admission {refuse}");
    }
    assert!(refused >= 3, "admissions={admissions}, refused={refused}");
    println!("late-source pass admissions={admissions} refused_runs={refused}");
}

/// 10,000 rows in one stored chunk; every body is distinct and `width`
/// bytes long, so a full window decodes 8192 x `width` value bytes.
fn width_fixture(width: usize) -> (bytes::Bytes, SchemaRef) {
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            columns_complete: true,
            ..Default::default()
        },
        false,
    );
    let mut state = 7u64;
    let bodies: Vec<String> = (0..10_000)
        .map(|row| {
            let mut body = format!("{row:08}");
            while body.len() < width {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                body.push((b'a' + (state % 26) as u8) as char);
            }
            body
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values((1..=10_000).rev())),
            Arc::new(StringArray::from_iter_values(&bodies)),
        ],
    )
    .unwrap();
    writer
        .push_batch_with_source(
            &batch,
            &StringArray::from_iter_values((0..10_000).map(|row| format!("{{\"row\":{row}}}"))),
            None,
        )
        .unwrap();
    let mut fields = schema.fields().to_vec();
    fields.push(Arc::new(Field::new(SOURCE_COL_NAME, DataType::Utf8, true)));
    (
        bytes::Bytes::from(writer.finish().unwrap().0),
        Arc::new(Schema::new(fields)),
    )
}

#[test]
fn late_source_charge_follows_the_predicate_value_width() {
    use datafusion::physical_plan::expressions::LikeExpr;
    // (registry type, value width) -> (the pass's peak charge, the pool's peak)
    let peak = |view: bool, width: usize| {
        let (data, schema) = width_fixture(width);
        let schema = if view {
            fulltext_schema(&schema)
        } else {
            schema
        };
        let pattern = if view {
            ScalarValue::Utf8View(Some("00001234%".into()))
        } else {
            ScalarValue::Utf8(Some("00001234%".into()))
        };
        let expr: Arc<dyn PhysicalExpr> = Arc::new(LikeExpr::new(
            false,
            false,
            Arc::new(Column::new("body", 1)),
            Arc::new(Literal::new(pattern)),
        ));
        let predicate = LateSourcePredicate::try_new(&expr, &schema)
            .unwrap()
            .unwrap();
        let probe = ProbePool::new(0);
        let pool: Arc<dyn MemoryPool> = probe.clone();
        let (operation, _) = pass_operation(&pool);
        let LateSourceDecision::Selected(selection) =
            select_charged(&predicate, &VixDocs::open(data).unwrap(), &operation).unwrap()
        else {
            panic!("one row matches")
        };
        assert_eq!(selection.rows.iter().collect::<Vec<_>>(), vec![1234]);
        let pool_peak = probe.peak.load(Ordering::Relaxed);
        assert!(pool_peak >= selection.peak_reserved);
        (selection.peak_reserved, pool_peak)
    };
    const MIB: usize = 1024 * 1024;
    let window_values = 8192 * 1024;
    // Narrow values: well below the 16 MiB the pass used to reserve flat.
    let (narrow, _) = peak(true, 16);
    assert!(narrow < 2 * MIB, "narrow={narrow}");
    // Wide values read as stored: one decoded window.
    let (wide, wide_pool) = peak(true, 1024);
    assert!(wide >= window_values, "wide={wide}");
    // Wide values cast to the registry's offset strings: the decoded
    // window and its copy are both reserved.
    let (cast, cast_pool) = peak(false, 1024);
    assert!(cast >= 2 * window_values, "cast={cast}");
    assert!(cast >= wide + window_values, "wide={wide}, cast={cast}");
    println!(
        "late-source peak charge narrow={narrow} wide={wide} (pool {wide_pool}) cast={cast} (pool {cast_pool})"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_sql_predicates_match_the_plain_scan() {
    // (condition, late-source outcome with the flag on)
    let complete = [
        // A lone string equality keeps the reader's own equality pass.
        ("body = 'ENOSPC needle'", "none"),
        ("_timestamp = 5000", "selected"),
        (
            "body = 'ENOSPC needle' OR message = 'ENOSPC second'",
            "selected",
        ),
        (
            "body IN ('ENOSPC needle', 'aaa', 'zzz', 'q1', 'q2')",
            "selected",
        ),
        ("body NOT IN ('ordinary', 'ENOSPC needle')", "selected"),
        // The planner folds this to no rows: nothing is scanned.
        ("body NOT IN ('ordinary', NULL)", "none"),
        ("body LIKE '%needle'", "selected"),
        ("body LIKE 'ENOSPC%'", "selected"),
        ("body LIKE '%NOSP%' OR message LIKE '%second%'", "selected"),
        ("body NOT LIKE '%ordinary%' AND body <> 'aaa'", "selected"),
        ("body IS NULL", "selected"),
        ("body IS NULL AND message IS NULL", "selected"),
        ("message IS NOT NULL", "selected"),
        (
            "(body IS NULL OR body LIKE 'z%') AND _timestamp < 9000",
            "selected",
        ),
        // `ghost` is proven absent from this file: every row is NULL. A
        // conjunct that rejects NULL skips the file before any pass.
        ("ghost = 'hidden'", "none"),
        ("ghost IS NOT NULL OR body = 'zzz'", "selected"),
        ("ghost IS NULL", "streaming"),
        // More than 2 percent of the rows match.
        ("body LIKE '%ordinary%'", "streaming"),
        ("body IS NOT NULL", "streaming"),
        ("_timestamp <= 201", "streaming"),
        // A predicate on the record itself never takes the pass.
        ("_source LIKE '%ENOSPC second%'", "none"),
        // Top-level AND conjuncts that do not touch `_source` are extracted while
        // `FilterExec` still evaluates `_source LIKE '%needle%'` on surviving rows.
        ("body LIKE '%ENOSPC%' AND _source LIKE '%needle%'", "selected"),
        ("_source IS NULL", "none"),
    ];
    // Without a completeness proof `ghost` can hide in `_source`.
    let legacy = [
        ("ghost = 'hidden'", "none"),
        ("ghost IS NULL", "streaming"),
        ("ghost IN ('hidden', 'a', 'b', 'c', 'd')", "streaming"),
        ("ghost LIKE '%idde%' AND body LIKE '%needle'", "streaming"),
        ("body LIKE '%needle'", "selected"),
        ("body IS NULL", "selected"),
    ];
    let mut unexpected = Vec::new();
    for (is_complete, cases) in [(true, &complete[..]), (false, &legacy[..])] {
        let (data, schema) = fixture(is_complete);
        let (ctx, _) = context(data, schema).await;
        for (condition, outcome) in cases {
            // No ORDER BY: the stored row order must be unchanged too.
            let sql = format!("SELECT * FROM t WHERE {condition}");
            let (old, old_metrics) = try_run(&ctx, &sql, false, false).await.unwrap();
            assert!(old_metrics.is_empty(), "{sql}: {old_metrics:?}");
            let (new, metrics) = try_run(&ctx, &sql, false, true).await.unwrap();
            assert_eq!(rows(&old), rows(&new), "complete={is_complete}: {sql}");
            let count = |name: &str| metrics.get(name).copied().unwrap_or(0);
            let seen = if count("vix_late_source_selected_files") == 1 {
                assert_eq!(
                    count("vix_late_source_selected_rows"),
                    rows(&new).len(),
                    "{sql}"
                );
                "selected"
            } else if count("vix_late_source_streaming_files") == 1 {
                "streaming"
            } else {
                assert!(metrics.is_empty(), "{sql}: {metrics:?}");
                "none"
            };
            if seen != *outcome {
                unexpected.push(format!(
                    "complete={is_complete}: {sql}: {seen}, not {outcome}: {metrics:?}"
                ));
            }
        }
    }
    assert!(unexpected.is_empty(), "{unexpected:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_refused_reservation_sql_matches_the_streaming_scan() {
    let (data, schema) = fixture(true);
    let sql = "SELECT * FROM t WHERE body IN ('ENOSPC needle', 'aaa', 'zzz', 'q1', 'q2') \
               OR message LIKE '%second%'";
    let (plain, _) = context(data.clone(), schema.clone()).await;
    let expected = rows(&run(&plain, sql, false).await);
    assert_eq!(expected.len(), 13);

    let probe = ProbePool::new(0);
    let (ctx, _) = context_pool(data.clone(), schema.clone(), false, Some(probe.clone())).await;
    let (batches, metrics) = try_run(&ctx, sql, false, true).await.unwrap();
    assert_eq!(rows(&batches), expected);
    assert_eq!(metrics.get("vix_late_source_selected_files"), Some(&1));
    let admissions = probe.admissions.load(Ordering::Relaxed);

    // Refuse each admission of the query in turn. A refusal inside the pass
    // keeps the streaming scan and the same rows; one outside it fails the
    // query as before. No refusal may change the rows.
    let (mut fell_back, mut failed) = (0, 0);
    for refuse in 1..=admissions {
        let probe = ProbePool::new(refuse);
        let pool: Arc<dyn MemoryPool> = probe.clone();
        let (ctx, _) = context_pool(data.clone(), schema.clone(), false, Some(pool.clone())).await;
        match try_run(&ctx, sql, false, true).await {
            Ok((batches, metrics)) => {
                assert_eq!(rows(&batches), expected, "admission {refuse}");
                if metrics.get("vix_late_source_memory_refused_files") == Some(&1) {
                    assert_eq!(metrics.get("vix_late_source_selected_files"), None);
                    fell_back += 1;
                }
            }
            Err(error) => {
                assert!(
                    matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                    "admission {refuse}: {error}"
                );
                failed += 1;
            }
        }
        wait_released(&pool).await;
    }
    assert!(
        fell_back >= 3,
        "admissions={admissions}, fell_back={fell_back}, failed={failed}"
    );
    println!("late-source sql admissions={admissions} fell_back={fell_back} failed={failed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_str_match_matches_the_plain_scan() {
    // (condition, rows, late-source outcome with the flag on)
    let complete = [
        ("str_match(body, 'needle')", 10, "selected"),
        ("str_match(body, 'ENOSPC n')", 10, "selected"),
        ("str_match(body, 'enospc')", 0, "selected"),
        (
            "str_match_ignore_case(body, 'enospc NEEDLE')",
            10,
            "selected",
        ),
        ("match_field(body, 'needle')", 10, "selected"),
        ("match_field_ignore_case(message, 'SECOND')", 1, "selected"),
        (
            "str_match_ignore_case(body, 'AAA') OR str_match(message, 'second')",
            2,
            "selected",
        ),
        // NULL bodies are neither a match nor a non-match.
        ("NOT str_match(body, 'ordinary')", 12, "selected"),
        (
            "NOT str_match_ignore_case(body, 'ORDINARY') AND body <> 'zzz'",
            11,
            "selected",
        ),
        (
            "str_match(body, 'needle') AND _timestamp < 9000",
            9,
            "selected",
        ),
        (
            "str_match(body, 'needle') OR body IN ('aaa', 'zzz', 'q1', 'q2', 'q3')",
            12,
            "selected",
        ),
        (
            "body LIKE '%need%' AND str_match_ignore_case(body, 'Needle')",
            10,
            "selected",
        ),
        ("str_match(body, 'needle') OR body IS NULL", 20, "selected"),
        // The LIKE forms of the evaluator: case-insensitive, negated, `_`.
        ("body ILIKE '%enospc%'", 10, "selected"),
        ("body NOT ILIKE '%ORDINARY%'", 12, "selected"),
        ("body LIKE 'ENOSPC_needle'", 10, "selected"),
        (
            "body ILIKE 'enospc_NEEDLE' OR str_match(message, 'second')",
            11,
            "selected",
        ),
        ("body ILIKE '%ORDINARY%'", 9978, "streaming"),
        // More than 2 percent of the rows match.
        ("str_match(body, 'ordinary')", 9978, "streaming"),
        ("str_match(body, '')", 9990, "streaming"),
        ("str_match_ignore_case(body, 'O')", 9988, "streaming"),
        // `ghost` is proven absent: the file is skipped before any pass.
        ("str_match(ghost, 'hidden')", 0, "none"),
        (
            "str_match(ghost, 'hidden') OR str_match(body, 'zzz')",
            1,
            "selected",
        ),
        // The record itself, and anything but a plain column, keep the scan.
        ("str_match(_source, 'ENOSPC second')", 1, "none"),
        // Top-level AND extracts `str_match(body, 'needle')`; `FilterExec` still
        // enforces `str_match(_source, 'ENOSPC')` on surviving rows.
        (
            "str_match(body, 'needle') AND str_match(_source, 'ENOSPC')",
            10,
            "selected",
        ),
        ("str_match(coalesce(body, ''), 'needle')", 10, "none"),
        ("str_match(lower(body), 'needle')", 10, "none"),
    ];
    // Without a completeness proof `ghost` can hide in `_source`.
    let legacy = [
        ("str_match(ghost, 'hidden')", 10_000, "streaming"),
        (
            "str_match_ignore_case(ghost, 'HIDDEN') AND str_match(body, 'zzz')",
            1,
            "streaming",
        ),
        ("str_match(body, 'needle')", 10, "selected"),
    ];
    let mut unexpected = Vec::new();
    for (is_complete, cases) in [(true, &complete[..]), (false, &legacy[..])] {
        let (data, stored) = fixture(is_complete);
        // The registry types strings as offsets (cast in the pass) or views.
        for (registry, schema) in [("utf8", stored.clone()), ("view", fulltext_schema(&stored))] {
            let (ctx, _) = context(data.clone(), schema).await;
            for (condition, count, outcome) in cases {
                let sql = format!("SELECT * FROM t WHERE {condition}");
                let label = format!("complete={is_complete} {registry}: {sql}");
                let (old, old_metrics) = try_run(&ctx, &sql, false, false).await.unwrap();
                assert!(old_metrics.is_empty(), "{label}: {old_metrics:?}");
                let (new, metrics) = try_run(&ctx, &sql, false, true).await.unwrap();
                assert_eq!(rows(&old), rows(&new), "{label}");
                assert_eq!(rows(&new).len(), *count, "{label}");
                let seen = if metrics.get("vix_late_source_selected_files") == Some(&1) {
                    assert_eq!(
                        metrics.get("vix_late_source_selected_rows").copied(),
                        Some(*count),
                        "{label}"
                    );
                    "selected"
                } else if metrics.get("vix_late_source_streaming_files") == Some(&1) {
                    "streaming"
                } else {
                    assert!(metrics.is_empty(), "{label}: {metrics:?}");
                    "none"
                };
                if seen != *outcome {
                    unexpected.push(format!("{label}: {seen}, not {outcome}: {metrics:?}"));
                }
            }
        }
    }
    assert!(unexpected.is_empty(), "{unexpected:#?}");
}

fn str_match_body(schema: &Schema, fold: bool, needle: &str) -> LateSourcePredicate {
    use crate::datafusion::udf::str_match_udf::{STR_MATCH_IGNORE_CASE_UDF, STR_MATCH_UDF};
    let udf = if fold {
        STR_MATCH_IGNORE_CASE_UDF.clone()
    } else {
        STR_MATCH_UDF.clone()
    };
    let expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        udf.name(),
        Arc::new(udf.clone()),
        vec![
            Arc::new(Column::new("body", 1)),
            Arc::new(Literal::new(ScalarValue::Utf8(Some(needle.into())))),
        ],
        Arc::new(Field::new(udf.name(), DataType::Boolean, true)),
        Arc::new(datafusion::config::ConfigOptions::default()),
    ));
    LateSourcePredicate::try_new(&expr, schema)
        .unwrap()
        .unwrap()
}

#[test]
fn late_source_str_match_charge_and_refusal() {
    // 10,000 distinct 1 KiB bodies; one starts with "00001234".
    let (data, stored) = width_fixture(1024);
    let schema = fulltext_schema(&stored);
    let docs = VixDocs::open(data).unwrap();
    let peak = |fold: bool| {
        let predicate = str_match_body(&schema, fold, "00001234");
        let probe = ProbePool::new(0);
        let pool: Arc<dyn MemoryPool> = probe.clone();
        let (operation, live) = pass_operation(&pool);
        let LateSourceDecision::Selected(selection) =
            select_charged(&predicate, &docs, &operation).unwrap()
        else {
            panic!("one row matches")
        };
        assert_eq!(selection.rows.iter().collect::<Vec<_>>(), vec![1234]);
        assert!(probe.peak.load(Ordering::Relaxed) >= selection.peak_reserved);
        let peak = selection.peak_reserved;
        drop(selection);
        assert_eq!(live.load(Ordering::Relaxed), 0);
        (peak, probe.admissions.load(Ordering::Relaxed))
    };
    let (plain, admissions) = peak(false);
    let (folded, _) = peak(true);
    // One decoded window of 8192 x 1 KiB values, as for LIKE; folding case
    // adds the transient lowercased copy of the longest value.
    assert!(plain >= 8192 * 1024, "plain={plain}");
    assert_eq!(folded, plain + 3 * 1024);

    // Every admission refused in turn: the pass gives up, nothing stays.
    let predicate = str_match_body(&schema, true, "00001234");
    let mut refused = 0;
    for refuse in 1..=admissions {
        let probe = ProbePool::new(refuse);
        let pool: Arc<dyn MemoryPool> = probe.clone();
        let (operation, live) = pass_operation(&pool);
        let decision = select_charged(&predicate, &docs, &operation).unwrap();
        if probe.admissions.load(Ordering::Relaxed) >= refuse {
            refused += 1;
            assert!(
                matches!(
                    decision,
                    LateSourceDecision::Streaming(StreamingReason::MemoryRefused)
                ),
                "admission {refuse}: {decision:?}"
            );
        } else {
            assert_eq!(selected_rows(decision).matched(), 1, "admission {refuse}");
        }
        assert_eq!(live.load(Ordering::Relaxed), 0, "admission {refuse}");
        drop(operation);
        assert_eq!(pool.reserved(), 0, "admission {refuse}");
    }
    assert!(refused >= 3, "admissions={admissions}, refused={refused}");
    println!("late-source str_match peak plain={plain} folded={folded} admissions={admissions}");
}

#[tokio::test(flavor = "multi_thread")]
async fn late_source_str_match_refused_reservation_sql_matches_the_streaming_scan() {
    let (data, schema) = fixture(true);
    let schema = fulltext_schema(&schema);
    let sql = "SELECT * FROM t WHERE str_match_ignore_case(body, 'NEEDLE') \
               OR str_match(message, 'second')";
    let (plain, _) = context(data.clone(), schema.clone()).await;
    let expected = rows(&run(&plain, sql, false).await);
    assert_eq!(expected.len(), 11);

    let probe = ProbePool::new(0);
    let (ctx, _) = context_pool(data.clone(), schema.clone(), false, Some(probe.clone())).await;
    let (batches, metrics) = try_run(&ctx, sql, false, true).await.unwrap();
    assert_eq!(rows(&batches), expected);
    assert_eq!(metrics.get("vix_late_source_selected_files"), Some(&1));
    let admissions = probe.admissions.load(Ordering::Relaxed);

    let (mut fell_back, mut failed) = (0, 0);
    for refuse in 1..=admissions {
        let probe = ProbePool::new(refuse);
        let pool: Arc<dyn MemoryPool> = probe.clone();
        let (ctx, _) = context_pool(data.clone(), schema.clone(), false, Some(pool.clone())).await;
        match try_run(&ctx, sql, false, true).await {
            Ok((batches, metrics)) => {
                assert_eq!(rows(&batches), expected, "admission {refuse}");
                if metrics.get("vix_late_source_memory_refused_files") == Some(&1) {
                    assert_eq!(metrics.get("vix_late_source_selected_files"), None);
                    fell_back += 1;
                }
            }
            Err(error) => {
                assert!(
                    matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                    "admission {refuse}: {error}"
                );
                failed += 1;
            }
        }
        wait_released(&pool).await;
    }
    assert!(
        fell_back >= 3,
        "admissions={admissions}, fell_back={fell_back}, failed={failed}"
    );
    println!(
        "late-source str_match sql admissions={admissions} fell_back={fell_back} failed={failed}"
    );
}

fn fixture_v4(complete: bool) -> (bytes::Bytes, SchemaRef) {
    use vortex_index::{VixV4WriteOptions, VixV4Writer};
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("app", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
        Field::new("message", DataType::Utf8, true),
    ]));
    let mut writer = VixV4Writer::new(
        &schema,
        VixV4WriteOptions {
            page_rows: 1_000,
            stripe_pages: 4,
            source_block_rows: 64,
            columns_complete: complete,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let mut state = 0x1234_5678_9abc_def0u64;
    for base in (0..10_000usize).step_by(1_000) {
        let mut timestamps = Vec::with_capacity(1_000);
        let mut apps = Vec::with_capacity(1_000);
        let mut bodies = Vec::with_capacity(1_000);
        let mut messages = Vec::with_capacity(1_000);
        let mut sources = Vec::with_capacity(1_000);
        for row in base..base + 1_000 {
            let timestamp = (10_000 - row) as i64;
            let app = if row < 1_500 { "broad_app" } else { "other" };
            let body = match row {
                2_123 => Some("alpha_hit_token"),
                7_456 => Some("omega_hit_token"),
                _ => Some("ordinary_log_line"),
            };
            let message = (row == 2_123 || row == 5_000).then_some("msg_special_key");
            let padding: String = (0..1_024)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (b'a' + (state % 26) as u8) as char
                })
                .collect();
            timestamps.push(timestamp);
            apps.push(app);
            bodies.push(body);
            messages.push(message);
            sources.push(
                serde_json::json!({
                    "_timestamp": timestamp,
                    "app": app,
                    "body": body,
                    "message": message,
                    "padding": padding,
                    "ghost": if complete { None } else { Some("hidden_v4") }
                })
                .to_string(),
            );
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(timestamps)),
                Arc::new(StringArray::from(apps)),
                Arc::new(StringArray::from(bodies)),
                Arc::new(StringArray::from(messages)),
            ],
        )
        .unwrap();
        writer
            .push_batch_with_source_array(batch, &StringArray::from(sources), None)
            .unwrap();
    }
    let mut fields = schema.fields().to_vec();
    fields.push(Arc::new(Field::new(SOURCE_COL_NAME, DataType::Utf8, true)));
    fields.push(Arc::new(Field::new("ghost", DataType::Utf8, true)));
    (
        bytes::Bytes::from(writer.finish().unwrap().output.to_bytes().unwrap()),
        Arc::new(Schema::new(fields)),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn v4_wave_late_source_large_or_chain_broad_match_and_memory_refusal_e2e() {
    let (data, schema) = fixture_v4(true);
    let schema = fulltext_schema(&schema);

    // 1. Large (> 128 AST nodes) str_match_ignore_case OR chain across `body` and `message`:
    //    wave-level VixV4PageFilter must fire and dramatically cut `_source` bytes read.
    let mut arms = Vec::new();
    for i in 0..25 {
        arms.push(format!("str_match_ignore_case(body, 'miss_token_{i}')"));
        arms.push(format!("str_match_ignore_case(message, 'miss_msg_{i}')"));
    }
    arms.push("str_match_ignore_case(body, 'ALPHA_HIT')".to_string());
    arms.push("str_match_ignore_case(body, 'OMEGA_HIT')".to_string());
    let big_or_sql = format!(
        "SELECT _timestamp, _source FROM t WHERE {}",
        arms.join(" OR ")
    );
    let (ctx_off, store_off) = context(data.clone(), schema.clone()).await;
    let (old_batches, old_metrics) = try_run(&ctx_off, &big_or_sql, false, false).await.unwrap();
    let bytes_off = store_off.bytes.load(Ordering::Relaxed);
    assert!(old_metrics.is_empty());

    let (ctx_on, store_on) = context(data.clone(), schema.clone()).await;
    let (new_batches, metrics) = try_run(&ctx_on, &big_or_sql, false, true).await.unwrap();
    let bytes_on = store_on.bytes.load(Ordering::Relaxed);
    assert_eq!(rows(&old_batches), rows(&new_batches));
    assert_eq!(rows(&new_batches).len(), 2);
    assert_eq!(metrics.get("vix_late_source_selected_files"), Some(&1));
    assert_eq!(metrics.get("vix_late_source_selected_rows"), Some(&2));
    assert!(
        bytes_on * 3 < bytes_off,
        "v4 wave-level page filter must skip non-matching `_source` pages: on={bytes_on} off={bytes_off}"
    );

    // 2. Broad (> 2%) hit rate (15% of rows in pages 0..2): v4 wave-level filter has NO
    //    2% broad cutoff and still prunes pages 2..10 without reading their `_source`.
    let broad_sql = "SELECT _timestamp, _source FROM t WHERE str_match(app, 'broad_app') OR str_match(body, 'omega_hit')";
    let (ctx_broad_off, store_broad_off) = context(data.clone(), schema.clone()).await;
    let (broad_old, _) = try_run(&ctx_broad_off, broad_sql, false, false)
        .await
        .unwrap();
    let broad_bytes_off = store_broad_off.bytes.load(Ordering::Relaxed);

    let (ctx_broad_on, store_broad_on) = context(data.clone(), schema.clone()).await;
    let (broad_new, broad_metrics) = try_run(&ctx_broad_on, broad_sql, false, true)
        .await
        .unwrap();
    let broad_bytes_on = store_broad_on.bytes.load(Ordering::Relaxed);
    assert_eq!(rows(&broad_old), rows(&broad_new));
    assert_eq!(rows(&broad_new).len(), 1_501);
    assert_eq!(
        broad_metrics.get("vix_late_source_selected_files"),
        Some(&1)
    );
    assert_eq!(
        broad_metrics.get("vix_late_source_selected_rows"),
        Some(&1_501)
    );
    assert!(
        broad_bytes_on * 2 < broad_bytes_off,
        "v4 wave filter must still prune `_source` at 15% selectivity: on={broad_bytes_on} off={broad_bytes_off}"
    );

    // 3. Mixed AND where extracted non-`_source` conjunct matches more rows than the final
    //    `_source` predicate: `FilterExec` remains authoritative and produces exact rows.
    //    Also guards against v4 misclassifying `_source LIKE ...` as an absent `cols_v4` column!
    let src_like_sql = "SELECT _timestamp, _source FROM t WHERE _source LIKE '%alpha_hit_token%'";
    let (ctx_src, _) = context(data.clone(), schema.clone()).await;
    let (src_old, _) = try_run(&ctx_src, src_like_sql, false, false).await.unwrap();
    let (src_new, _) = try_run(&ctx_src, src_like_sql, false, true).await.unwrap();
    assert_eq!(rows(&src_old), rows(&src_new));
    assert_eq!(rows(&src_new).len(), 1);

    let src_and_sql =
        "SELECT _timestamp, _source FROM t WHERE str_match(app, 'broad_app') AND _source LIKE '%\"_timestamp\":9999%'";
    let (src_and_old, _) = try_run(&ctx_src, src_and_sql, false, false).await.unwrap();
    let (src_and_new, src_and_metrics) = try_run(&ctx_src, src_and_sql, false, true).await.unwrap();
    assert_eq!(rows(&src_and_old), rows(&src_and_new));
    assert_eq!(rows(&src_and_new).len(), 1);
    assert_eq!(
        src_and_metrics.get("vix_late_source_selected_files"),
        Some(&1)
    );
    assert_eq!(
        src_and_metrics.get("vix_late_source_selected_rows"),
        Some(&1_500)
    );

    let mixed_sql = "SELECT _timestamp, _source FROM t WHERE str_match(app, 'broad_app') AND _source LIKE '%\"r\":%'";
    let (ctx_mix, _) = context(data.clone(), schema.clone()).await;
    let (mix_old, _) = try_run(&ctx_mix, mixed_sql, false, false).await.unwrap();
    let (mix_new, mix_metrics) = try_run(&ctx_mix, mixed_sql, false, true).await.unwrap();
    assert_eq!(rows(&mix_old), rows(&mix_new));
    assert!(rows(&mix_new).is_empty());
    assert_eq!(mix_metrics.get("vix_late_source_selected_files"), Some(&1));
    assert_eq!(
        mix_metrics.get("vix_late_source_selected_rows"),
        Some(&1_500)
    );

    // 4. Memory pool refusal during v4 `eval_page_batch` must fail open cleanly on the page
    //    (record `vix_late_source_memory_refused_files` and preserve exact rows) and release pool.
    let probe = ProbePool::new(0);
    let (ctx_p, _) = context_pool(data.clone(), schema.clone(), false, Some(probe.clone())).await;
    let (p_batches, p_metrics) = try_run(&ctx_p, &big_or_sql, false, true).await.unwrap();
    assert_eq!(rows(&p_batches), rows(&old_batches));
    assert_eq!(p_metrics.get("vix_late_source_selected_files"), Some(&1));
    let admissions = probe.admissions.load(Ordering::Relaxed);
    let mut fell_back = 0usize;
    for refuse in 1..=admissions {
        let probe = ProbePool::new(refuse);
        let pool: Arc<dyn MemoryPool> = probe.clone();
        let (ctx_r, _) =
            context_pool(data.clone(), schema.clone(), false, Some(pool.clone())).await;
        match try_run(&ctx_r, &big_or_sql, false, true).await {
            Ok((batches, metrics)) => {
                assert_eq!(rows(&batches), rows(&old_batches), "v4 admission {refuse}");
                if metrics.get("vix_late_source_memory_refused_files") == Some(&1) {
                    assert_eq!(metrics.get("vix_late_source_selected_files"), None);
                    fell_back += 1;
                }
            }
            Err(error) => {
                assert!(
                    matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                    "v4 admission {refuse}: {error}"
                );
            }
        }
        wait_released(&pool).await;
    }
    assert!(
        fell_back >= 1,
        "v4 eval_page_batch refusal should trigger fail-open at least once (admissions={admissions})"
    );

    // 5. Incomplete v4 file (`columns_complete = false`) referencing absent column `ghost`
    //    must fall back to streaming (`SourceDependent`) and still return the hidden rows.
    let (inc_data, inc_schema) = fixture_v4(false);
    let inc_schema = fulltext_schema(&inc_schema);
    let ghost_sql = "SELECT _timestamp, _source FROM t WHERE ghost LIKE '%hidden_v4%'";
    let (ctx_inc, _) = context(inc_data, inc_schema).await;
    let (inc_old, _) = try_run(&ctx_inc, ghost_sql, false, false).await.unwrap();
    let (inc_new, inc_metrics) = try_run(&ctx_inc, ghost_sql, false, true).await.unwrap();
    assert_eq!(rows(&inc_old), rows(&inc_new));
    assert_eq!(rows(&inc_new).len(), 10_000);
    assert_eq!(
        inc_metrics.get("vix_late_source_streaming_files"),
        Some(&1)
    );
}
