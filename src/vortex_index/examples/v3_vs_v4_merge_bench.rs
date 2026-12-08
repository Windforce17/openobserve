use std::{
    fs::File,
    io::{BufRead, BufReader},
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use arrow::{
    array::{Array, Float64Array, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use vortex_index::{
    DocIdMap, SOURCE_COL_NAME, TIMESTAMP_COL_NAME, VixDocs, VixDocsV4, VixQuery, VixRangeSource,
    VixReader, VixV4ScanOptions, VixV4StrPredicate, VixV4WriteOptions, VixV4Writer, VixWriter,
    VixWriterOptions, ZoneEntry, docs_widen_plan, merge_v4_passthrough,
};

struct SimS3 {
    data: Bytes,
    rtt: Duration,
    fetches: AtomicUsize,
    bytes: AtomicUsize,
}

impl SimS3 {
    fn new(data: Bytes, rtt: Duration) -> Arc<Self> {
        Arc::new(Self {
            data,
            rtt,
            fetches: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
        })
    }
    fn reset(&self) {
        self.fetches.store(0, Ordering::Relaxed);
        self.bytes.store(0, Ordering::Relaxed);
    }
    fn stats(&self) -> (usize, usize) {
        (
            self.fetches.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
        )
    }
}

impl VixRangeSource for SimS3 {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }
    fn fetch(&self, range: Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        self.bytes
            .fetch_add((range.end - range.start) as usize, Ordering::Relaxed);
        if !self.rtt.is_zero() {
            std::thread::sleep(self.rtt);
        }
        futures::future::ready(Ok(self.data.slice(range.start as usize..range.end as usize))).boxed()
    }
    fn fetch_many_sparse(
        &self,
        ranges: Vec<Range<u64>>,
        max_gap: u64,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        let mut sorted: Vec<Range<u64>> = ranges.iter().filter(|r| !r.is_empty()).cloned().collect();
        sorted.sort_unstable_by_key(|r| r.start);
        let mut coalesced: Vec<Range<u64>> = Vec::new();
        for r in sorted {
            if let Some(last) = coalesced.last_mut()
                && r.start <= last.end.saturating_add(max_gap)
            {
                last.end = last.end.max(r.end);
            } else {
                coalesced.push(r);
            }
        }
        let phys_bytes: u64 = coalesced.iter().map(|r| r.end - r.start).sum();
        self.fetches.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(phys_bytes as usize, Ordering::Relaxed);
        if !self.rtt.is_zero() && !coalesced.is_empty() {
            std::thread::sleep(self.rtt);
        }
        let out = ranges
            .into_iter()
            .map(|r| self.data.slice(r.start as usize..r.end as usize))
            .collect();
        futures::future::ready(Ok(out)).boxed()
    }
}

struct L0Chunk {
    batch: RecordBatch,
    sources: Vec<String>,
    ts_min: i64,
    ts_max: i64,
}

fn load_l0_chunks(path: &str, total_rows: usize, n_files: usize) -> (Vec<L0Chunk>, SchemaRef, usize) {
    let f = File::open(path).expect("open apisix ndjson");
    let mut rows = Vec::with_capacity(total_rows);
    let mut raw_bytes = 0usize;
    for line in BufReader::new(f).lines().take(total_rows) {
        let line = line.unwrap();
        raw_bytes += line.len();
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        rows.push((
            v["_timestamp"].as_i64().unwrap_or(0),
            v["response.status"].as_i64().unwrap_or(200),
            v["latency"].as_f64().unwrap_or(0.0),
            v["client_ip"].as_str().unwrap_or("").to_string(),
            v["route_id"].as_str().unwrap_or("").to_string(),
            v["request.uri"].as_str().unwrap_or("").to_string(),
            v["request.body"].as_str().unwrap_or("").to_string(),
            line,
        ));
    }

    let union_schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("response.status", DataType::Int64, true),
        Field::new("latency", DataType::Float64, true),
        Field::new("client_ip", DataType::Utf8, true),
        Field::new("route_id", DataType::Utf8, true),
        Field::new("request.uri", DataType::Utf8, true),
        Field::new("request.body", DataType::Utf8, true),
        Field::new("service_a", DataType::Utf8, true),
        Field::new("service_b", DataType::Utf8, true),
    ]));

    let per_file = rows.len() / n_files;
    let mut chunks = Vec::with_capacity(n_files);
    for fi in 0..n_files {
        // Interleave rows across L0 files (simulating multi-ingester concurrent flush -> overlapping timestamps!)
        let mut sub: Vec<_> = (0..per_file)
            .map(|k| rows[k * n_files + fi].clone())
            .collect();
        // Each individual L0 file is sorted `_timestamp DESC`.
        sub.sort_unstable_by(|a, b| b.0.cmp(&a.0));
        let ts_max = sub.first().unwrap().0;
        let ts_min = sub.last().unwrap().0;

        let ts: Vec<i64> = sub.iter().map(|r| r.0).collect();
        let st: Vec<i64> = sub.iter().map(|r| r.1).collect();
        let lat: Vec<f64> = sub.iter().map(|r| r.2).collect();
        let cip: Vec<String> = sub.iter().map(|r| r.3.clone()).collect();
        let rid: Vec<String> = sub.iter().map(|r| r.4.clone()).collect();
        let uri: Vec<String> = sub.iter().map(|r| r.5.clone()).collect();
        let body: Vec<String> = sub.iter().map(|r| r.6.clone()).collect();
        let sources: Vec<String> = sub.iter().map(|r| r.7.clone()).collect();

        // Schema drift: first half carries `service_a` (no `service_b`), second half carries `service_b` (no `service_a`).
        let mut fields = vec![
            Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
            Field::new("response.status", DataType::Int64, true),
            Field::new("latency", DataType::Float64, true),
            Field::new("client_ip", DataType::Utf8, true),
            Field::new("route_id", DataType::Utf8, true),
            Field::new("request.uri", DataType::Utf8, true),
            Field::new("request.body", DataType::Utf8, true),
        ];
        let mut cols: Vec<Arc<dyn Array>> = vec![
            Arc::new(Int64Array::from(ts)),
            Arc::new(Int64Array::from(st)),
            Arc::new(Float64Array::from(lat)),
            Arc::new(StringArray::from(cip)),
            Arc::new(StringArray::from(rid)),
            Arc::new(StringArray::from(uri)),
            Arc::new(StringArray::from(body)),
        ];
        if fi < n_files / 2 {
            fields.push(Field::new("service_a", DataType::Utf8, true));
            let sa: Vec<Option<String>> = (0..sub.len())
                .map(|i| (i % 4 == 0).then(|| format!("svc_a_{}", i % 8)))
                .collect();
            cols.push(Arc::new(StringArray::from(sa)));
        } else {
            fields.push(Field::new("service_b", DataType::Utf8, true));
            let sb: Vec<Option<String>> = (0..sub.len())
                .map(|i| (i % 5 == 0).then(|| format!("svc_b_{}", i % 10)))
                .collect();
            cols.push(Arc::new(StringArray::from(sb)));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
        chunks.push(L0Chunk {
            batch,
            sources,
            ts_min,
            ts_max,
        });
    }
    (chunks, union_schema, raw_bytes)
}

fn str_col_values(arr: &dyn Array) -> Vec<Option<String>> {
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        (0..a.len())
            .map(|i| a.is_valid(i).then(|| a.value(i).to_string()))
            .collect()
    } else if let Some(a) = arr.as_any().downcast_ref::<arrow::array::StringViewArray>() {
        (0..a.len())
            .map(|i| a.is_valid(i).then(|| a.value(i).to_string()))
            .collect()
    } else {
        panic!("unexpected string array {:?}", arr.data_type())
    }
}

fn main() {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/v4-bench-data/apisix_163k.ndjson".into());
    let total_rows: usize = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(163_840);
    let n_files: usize = std::env::args()
        .nth(3)
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);

    let (l0_chunks, union_schema, raw_bytes) = load_l0_chunks(&path, total_rows, n_files);
    println!(
        "Prepared {} L0 files ({} rows total, {:.1} MiB raw JSON, schema drift: service_a vs service_b, overlapping ts)\n",
        n_files,
        total_rows,
        raw_bytes as f64 / 1048576.0
    );

    // 1. Build 8 v3 L0 files (with `.vxi` sidecar indexes) and 8 v4 L0 files (paired with same `.vxi` sidecars).
    let mut v3_l0_data: Vec<Bytes> = Vec::with_capacity(n_files);
    let mut vxi_l0_sidecars: Vec<Bytes> = Vec::with_capacity(n_files);
    let mut v4_l0_data: Vec<Bytes> = Vec::with_capacity(n_files);

    let t_build_v3 = Instant::now();
    for ch in &l0_chunks {
        let mut opts = VixWriterOptions::default();
        opts.index_enabled = true;
        opts.docs_aligned_chunks = true;
        opts.docs_passthrough = true;
        let mut w = VixWriter::new(&ch.batch.schema(), opts, false);
        let src_arr = StringArray::from(ch.sources.clone());
        w.push_batch_with_source(&ch.batch, &src_arr, None).unwrap();
        let (d, idx) = w.finish().unwrap();
        v3_l0_data.push(Bytes::from(d));
        vxi_l0_sidecars.push(Bytes::from(idx.expect("sidecar .vxi")));
    }
    let build_v3_ms = t_build_v3.elapsed().as_secs_f64() * 1000.0;

    let t_build_v4 = Instant::now();
    for ch in &l0_chunks {
        let mut w = VixV4Writer::new(&ch.batch.schema(), VixV4WriteOptions::default(), false).unwrap();
        w.push_batch(ch.batch.clone(), ch.sources.clone(), None).unwrap();
        let fin = w.finish().unwrap();
        v4_l0_data.push(Bytes::from(fin.output.to_bytes().unwrap()));
    }
    let build_v4_ms = t_build_v4.elapsed().as_secs_f64() * 1000.0;

    let sum_v3_l0: usize = v3_l0_data.iter().map(|b| b.len()).sum();
    let sum_v4_l0: usize = v4_l0_data.iter().map(|b| b.len()).sum();
    let sum_vxi_l0: usize = vxi_l0_sidecars.iter().map(|b| b.len()).sum();
    println!("=== L0 BUILD ({n_files} files) ===");
    println!(
        "v3 L0 data+idx: {:.2} MiB data + {:.2} MiB .vxi | build={:.1} ms",
        sum_v3_l0 as f64 / 1048576.0,
        sum_vxi_l0 as f64 / 1048576.0,
        build_v3_ms
    );
    println!(
        "v4 L0 data    : {:.2} MiB data (same .vxi)     | build={:.1} ms\n",
        sum_v4_l0 as f64 / 1048576.0,
        build_v4_ms
    );

    // 2. MERGE A: v3 Full Decode/Re-encode Data Merge (concat order, schema widened)
    let t_m3_reenc = Instant::now();
    let mut w3_reenc = VixWriter::new(
        &union_schema,
        VixWriterOptions {
            index_enabled: false,
            concat_row_order: true,
            ..Default::default()
        },
        false,
    );
    for (i, d_bytes) in v3_l0_data.iter().enumerate() {
        let docs = VixDocs::open(d_bytes.clone()).unwrap();
        let has_a = docs.schema().field_with_name("service_a").is_ok();
        let has_b = docs.schema().field_with_name("service_b").is_ok();
        docs.scan_docs(None, None, None, &mut |b| {
            let n = b.num_rows();
            let src_idx = b.schema().index_of(SOURCE_COL_NAME).unwrap();
            let src_vals = str_col_values(b.column(src_idx).as_ref());
            let src_arr = StringArray::from(
                src_vals
                    .into_iter()
                    .map(|o| o.unwrap_or_default())
                    .collect::<Vec<_>>(),
            );
            let mut cols: Vec<Arc<dyn Array>> = Vec::with_capacity(union_schema.fields().len());
            for f in union_schema.fields() {
                if let Ok(idx) = b.schema().index_of(f.name()) {
                    let c = b.column(idx);
                    if c.data_type() != f.data_type() {
                        cols.push(arrow::compute::cast(c, f.data_type()).unwrap());
                    } else {
                        cols.push(Arc::clone(c));
                    }
                } else {
                    cols.push(arrow::array::new_null_array(f.data_type(), n));
                }
            }
            let _ = (has_a, has_b, i);
            let widened = RecordBatch::try_new(Arc::clone(&union_schema), cols).unwrap();
            w3_reenc.push_batch_with_source(&widened, &src_arr, None)?;
            Ok(())
        })
        .unwrap();
    }
    let (v3_reenc_merged, _) = w3_reenc.finish().unwrap();
    let m3_reenc_ms = t_m3_reenc.elapsed().as_secs_f64() * 1000.0;

    // 3. MERGE B: v3 #51c Passthrough Encoded-Chunk Data Merge (prod's fastest v3 merge path!)
    let t_m3_pt = Instant::now();
    let mut w3_pt = VixWriter::new(
        &union_schema,
        VixWriterOptions {
            index_enabled: false,
            docs_passthrough: true,
            concat_row_order: true,
            ..Default::default()
        },
        false,
    );
    let target_docs_schema = w3_pt.docs_schema().clone();
    let mut total_sliced_windows = 0u64;
    for (i, d_bytes) in v3_l0_data.iter().enumerate() {
        let docs = VixDocs::open(d_bytes.clone()).unwrap();
        let zones: Vec<ZoneEntry> = docs
            .zone_chunks()
            .unwrap()
            .iter()
            .map(|z| (z.row_count, z.ts_min, z.ts_max))
            .collect();
        let stats = docs.spliceable_stats().unwrap().unwrap();
        let widen = docs_widen_plan(docs.schema(), &target_docs_schema).unwrap();
        let reg = [docs.row_count()];
        w3_pt
            .begin_docs_encoded_run(
                docs.row_count(),
                l0_chunks[i].ts_min,
                l0_chunks[i].ts_max,
                &zones,
                &stats,
                Some(&reg),
            )
            .unwrap();
        total_sliced_windows += docs
            .scan_docs_encoded_chunks(&mut |chunk| w3_pt.push_docs_encoded_chunk(widen.widen(chunk)?))
            .unwrap();
        w3_pt.finish_docs_encoded_run().unwrap();
    }
    let (v3_pt_merged_vec, _) = w3_pt.finish().unwrap();
    let v3_pt_merged = Bytes::from(v3_pt_merged_vec);
    let m3_pt_ms = t_m3_pt.elapsed().as_secs_f64() * 1000.0;

    // 4. MERGE C: v4 Zero-Decode Passthrough Data Merge (`merge_v4_passthrough`)
    let t_m4_pt = Instant::now();
    let v4_inputs: Vec<VixDocsV4> = v4_l0_data
        .iter()
        .map(|b| VixDocsV4::open(b.clone()).unwrap())
        .collect();
    let v4_merged_fin = merge_v4_passthrough(&v4_inputs, None).unwrap();
    let v4_pt_merged = Bytes::from(v4_merged_fin.output.to_bytes().unwrap());
    let m4_pt_ms = t_m4_pt.elapsed().as_secs_f64() * 1000.0;

    // 5. MERGE .vxi SIDECAR INDEX using VixReader over v4 L0 data + L0 .vxi sidecars!
    let t_idx_merge = Instant::now();
    let v4_readers: Vec<VixReader> = v4_l0_data
        .iter()
        .zip(&vxi_l0_sidecars)
        .map(|(d, idx)| VixReader::open_with_index(d.clone(), Some(idx.clone())).unwrap())
        .collect();
    let reader_refs: Vec<&VixReader> = v4_readers.iter().collect();
    let mut doc_maps = Vec::with_capacity(n_files);
    let mut off = 0u32;
    for r in &v4_readers {
        doc_maps.push(DocIdMap::Offset(off));
        off += r.row_count() as u32;
    }
    let mut w_idx = VixWriter::new(
        &union_schema,
        VixWriterOptions {
            index_enabled: true,
            docs_passthrough: true,
            concat_row_order: true,
            ..Default::default()
        },
        false,
    );
    w_idx.check_merge_inputs(&reader_refs).unwrap();
    w_idx.merge_input_indexes(&reader_refs, &doc_maps, 4).unwrap();
    // Push 0-cost minimal dummy? Actually verify using `finish_index_only` or build via v3 pt + merged index!
    // Check if `w_idx` produces `.vxi` directly when paired with v3 passthrough:
    for (i, d_bytes) in v3_l0_data.iter().enumerate() {
        let docs = VixDocs::open(d_bytes.clone()).unwrap();
        let zones: Vec<ZoneEntry> = docs
            .zone_chunks()
            .unwrap()
            .iter()
            .map(|z| (z.row_count, z.ts_min, z.ts_max))
            .collect();
        let stats = docs.spliceable_stats().unwrap().unwrap();
        let widen = docs_widen_plan(docs.schema(), &target_docs_schema).unwrap();
        let reg = [docs.row_count()];
        w_idx
            .begin_docs_encoded_run(
                docs.row_count(),
                l0_chunks[i].ts_min,
                l0_chunks[i].ts_max,
                &zones,
                &stats,
                Some(&reg),
            )
            .unwrap();
        docs.scan_docs_encoded_chunks(&mut |chunk| w_idx.push_docs_encoded_chunk(widen.widen(chunk)?))
            .unwrap();
        w_idx.finish_docs_encoded_run().unwrap();
    }
    let (v3_full_merged_data, merged_vxi_opt) = w_idx.finish().unwrap();
    let merged_vxi = Bytes::from(merged_vxi_opt.expect("merged .vxi sidecar"));
    let idx_plus_v3_ms = t_idx_merge.elapsed().as_secs_f64() * 1000.0;

    println!("=== MERGE BENCHMARK ({n_files} L0 -> 1 L1, {total_rows} rows, {:.1} MiB raw) ===", raw_bytes as f64 / 1048576.0);
    println!(
        "v3 full decode+reencode : {:7.2} ms | out={:6.2} MiB ({:5.2}x) | raw={:7.0} MiB/s",
        m3_reenc_ms,
        v3_reenc_merged.len() as f64 / 1048576.0,
        raw_bytes as f64 / v3_reenc_merged.len() as f64,
        (raw_bytes as f64 / 1048576.0) / (m3_reenc_ms / 1000.0)
    );
    println!(
        "v3 #51c passthrough     : {:7.2} ms | out={:6.2} MiB ({:5.2}x) | raw={:7.0} MiB/s | sliced_win={total_sliced_windows}",
        m3_pt_ms,
        v3_pt_merged.len() as f64 / 1048576.0,
        raw_bytes as f64 / v3_pt_merged.len() as f64,
        (raw_bytes as f64 / 1048576.0) / (m3_pt_ms / 1000.0)
    );
    println!(
        "v4 merge_v4_passthrough : {:7.2} ms | out={:6.2} MiB ({:5.2}x) | raw={:7.0} MiB/s | vs v3-pt={:.2}x | vs v3-reenc={:.1}x",
        m4_pt_ms,
        v4_pt_merged.len() as f64 / 1048576.0,
        raw_bytes as f64 / v4_pt_merged.len() as f64,
        (raw_bytes as f64 / 1048576.0) / (m4_pt_ms / 1000.0),
        m3_pt_ms / m4_pt_ms,
        m3_reenc_ms / m4_pt_ms
    );
    println!(
        "(Note: merged .vxi sidecar = {:.2} MiB; v3-pt+vxi total = {:.1} ms)\n",
        merged_vxi.len() as f64 / 1048576.0,
        idx_plus_v3_ms
    );

    // 6. FULL CORRECTNESS VERIFICATION OF MERGED FILES!
    let d3m = VixDocs::open(v3_pt_merged.clone()).unwrap();
    let d4m = VixDocs::open(v4_pt_merged.clone()).unwrap();
    assert_eq!(d3m.row_count(), total_rows as u64);
    assert_eq!(d4m.row_count(), total_rows as u64);
    assert_eq!(d3m.ts_desc_row_ranges(), d4m.ts_desc_row_ranges());
    assert_eq!(d4m.ts_desc_row_ranges().unwrap().len(), n_files);

    // 6a. Exact row-by-row parity on widened columns (`service_a`, `service_b`) + `_timestamp` + `_source`!
    let check_proj = vec![
        TIMESTAMP_COL_NAME.to_string(),
        "route_id".to_string(),
        "service_a".to_string(),
        "service_b".to_string(),
        SOURCE_COL_NAME.to_string(),
    ];
    let sample_ids: Vec<u64> = (0..200).map(|k| (k * (total_rows / 200)) as u64).collect();
    let b3 = d3m.read_docs(Some(&check_proj), Some(sample_ids.clone()), None).unwrap();
    let b4 = d4m.read_docs(Some(&check_proj), Some(sample_ids.clone()), None).unwrap();
    let collect_tuple = |batches: &[RecordBatch]| -> Vec<(i64, Option<String>, Option<String>, Option<String>, Option<String>)> {
        let mut out = Vec::new();
        for b in batches {
            let ts = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let rid = str_col_values(b.column(1).as_ref());
            let sa = str_col_values(b.column(2).as_ref());
            let sb = str_col_values(b.column(3).as_ref());
            let src = str_col_values(b.column(4).as_ref());
            for i in 0..b.num_rows() {
                out.push((ts.value(i), rid[i].clone(), sa[i].clone(), sb[i].clone(), src[i].clone()));
            }
        }
        out
    };
    assert_eq!(collect_tuple(&b3), collect_tuple(&b4), "merged schema-widened row parity mismatch!");

    // 6b. Verify merged `.vxi` sidecar paired with merged v4 data object via `VixReader`!
    let vr3 = VixReader::open_with_index(Bytes::from(v3_full_merged_data), Some(merged_vxi.clone())).unwrap();
    let vr4 = VixReader::open_with_index(v4_pt_merged.clone(), Some(merged_vxi.clone())).unwrap();
    let q = VixQuery::Exact {
        field: "route_id".into(),
        token: b"route_0000".to_vec(),
    };
    let bm3 = vr3.eval(&q).unwrap();
    let bm4 = vr4.eval(&q).unwrap();
    assert_eq!(bm3.count_set_bits(), bm4.count_set_bits());
    let first20: Vec<u64> = bm4.set_indices().take(20).map(|i| i as u64).collect();
    let r3_pt = vr3.read_docs_columns_rows(&[TIMESTAMP_COL_NAME, "route_id", SOURCE_COL_NAME], &first20).unwrap();
    let r4_pt = vr4.read_docs_columns_rows(&[TIMESTAMP_COL_NAME, "route_id", SOURCE_COL_NAME], &first20).unwrap();
    assert_eq!(
        str_col_values(r3_pt.column(2).as_ref()),
        str_col_values(r4_pt.column(2).as_ref()),
        "merged v4 + merged .vxi sidecar point-read parity mismatch!"
    );

    // 7. POST-MERGE QUERY PERFORMANCE ON THE MERGED L1 CONCAT FILE!
    println!("=== POST-MERGE QUERY PERFORMANCE (MERGED 8-FILE CONCAT L1, {total_rows} rows) ===");

    // 7a. 100 random `_source` point reads (warm + simulated 40ms S3)
    let pt_ids: Vec<u64> = (0..100).map(|k| (k * (total_rows / 100) + 17) as u64).collect();
    let t0 = Instant::now();
    let _ = d3m.read_docs(Some(&[SOURCE_COL_NAME.to_string()]), Some(pt_ids.clone()), None).unwrap();
    let pt3_w = t0.elapsed().as_secs_f64() * 1000.0;

    let t0 = Instant::now();
    let _ = d4m.read_docs(Some(&[SOURCE_COL_NAME.to_string()]), Some(pt_ids.clone()), None).unwrap();
    let pt4_w = t0.elapsed().as_secs_f64() * 1000.0;

    let rtt = Duration::from_millis(40);
    let s3_3 = SimS3::new(v3_pt_merged.clone(), rtt);
    let d3_s3 = VixDocs::open_ranged(Arc::clone(&s3_3) as Arc<dyn VixRangeSource>).unwrap();
    s3_3.reset();
    let t0 = Instant::now();
    let _ = d3_s3.read_docs(Some(&[SOURCE_COL_NAME.to_string()]), Some(pt_ids.clone()), None).unwrap();
    let pt3_s3 = t0.elapsed().as_secs_f64() * 1000.0;
    let (pt3_f, pt3_b) = s3_3.stats();

    let s3_4 = SimS3::new(v4_pt_merged.clone(), rtt);
    let d4_s3 = VixDocs::open_ranged(Arc::clone(&s3_4) as Arc<dyn VixRangeSource>).unwrap();
    s3_4.reset();
    let t0 = Instant::now();
    let _ = d4_s3.read_docs(Some(&[SOURCE_COL_NAME.to_string()]), Some(pt_ids.clone()), None).unwrap();
    let pt4_s3 = t0.elapsed().as_secs_f64() * 1000.0;
    let (pt4_f, pt4_b) = s3_4.stats();

    println!("100pt _source Warm : v3-merged={:7.2} ms | v4-merged={:6.2} ms | speedup={:5.1}x", pt3_w, pt4_w, pt3_w / pt4_w);
    println!(
        "100pt _source S340m: v3-merged={:7.2} ms ({} RTT, {:.2} MiB) | v4-merged={:6.2} ms ({} RTT, {:.2} MiB) | speedup={:4.1}x | bytes={:.1}x less",
        pt3_s3, pt3_f, pt3_b as f64 / 1048576.0,
        pt4_s3, pt4_f, pt4_b as f64 / 1048576.0,
        pt3_s3 / pt4_s3,
        pt3_b as f64 / pt4_b.max(1) as f64
    );

    // 7b. K-way `ORDER BY _timestamp DESC LIMIT 100` (`scan_docs_ts_desc_merged`) on 8-region concat file!
    let t0 = Instant::now();
    let mut ts3_ord = Vec::new();
    d3m.scan_docs_ts_desc_merged(
        Some(&[TIMESTAMP_COL_NAME.to_string(), "route_id".to_string(), SOURCE_COL_NAME.to_string()]),
        None,
        None,
        &[],
        Some(100),
        &mut || Ok(()),
        &mut |b| {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..a.len() { ts3_ord.push(a.value(i)); }
            Ok(())
        },
    ).unwrap();
    let ord3_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let t0 = Instant::now();
    let mut ts4_ord = Vec::new();
    d4m.scan_docs_ts_desc_merged(
        Some(&[TIMESTAMP_COL_NAME.to_string(), "route_id".to_string(), SOURCE_COL_NAME.to_string()]),
        None,
        None,
        &[],
        Some(100),
        &mut || Ok(()),
        &mut |b| {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..a.len() { ts4_ord.push(a.value(i)); }
            Ok(())
        },
    ).unwrap();
    let ord4_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(ts3_ord, ts4_ord, "k-way ts_desc merge LIMIT 100 parity mismatch!");
    assert!(ts4_ord.windows(2).all(|w| w[0] >= w[1]));
    println!("ORDER BY _ts DESC LIMIT 100 (_source): v3-merged={:7.2} ms | v4-merged={:6.2} ms | speedup={:5.1}x", ord3_ms, ord4_ms, ord3_ms / ord4_ms);

    // 7c. Unindexed `str_match(request.body, 'RARE_NEEDLE_XYZ_')` + `SELECT _source LIMIT 50`
    let t0 = Instant::now();
    let mut v3_str_hits = 0usize;
    d3m.scan_docs_selection_opts(
        Some(&[SOURCE_COL_NAME.to_string(), "request.body".to_string()]),
        None,
        None,
        &[],
        None,
        8,
        &mut |b| {
            let vals = str_col_values(b.column(1).as_ref());
            let finder = memchr::memmem::Finder::new(b"RARE_NEEDLE_XYZ_");
            for v in vals.into_iter().flatten() {
                if finder.find(v.as_bytes()).is_some() { v3_str_hits += 1; }
            }
            Ok(())
        },
    ).unwrap();
    let str3_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let d4_inner = d4m.as_v4().unwrap();
    let t0 = Instant::now();
    let mut v4_str_hits = 0usize;
    d4_inner.scan_page_range(
        0..d4_inner.page_count(),
        &[SOURCE_COL_NAME],
        None,
        None,
        &[],
        &[VixV4StrPredicate::substring(
            "request.body",
            "RARE_NEEDLE_XYZ_",
            false,
        )],
        &VixV4ScanOptions { limit: Some(50), ..Default::default() },
        &mut |b| { v4_str_hits += b.num_rows(); Ok(()) },
    ).unwrap();
    let str4_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(v4_str_hits, 50);
    let _ = v3_str_hits;
    println!("Unindexed str_match + SELECT * LIM 50: v3-merged={:7.2} ms | v4-merged={:6.2} ms | speedup={:5.1}x", str3_ms, str4_ms, str3_ms / str4_ms);

    // 7d. Full-table `GROUP BY route_id` on merged file!
    let t0 = Instant::now();
    let mut g3: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    d3m.scan_docs_selection_opts(Some(&["route_id".to_string()]), None, None, &[], None, 8, &mut |b| {
        for v in str_col_values(b.column(0).as_ref()).into_iter().flatten() {
            *g3.entry(v).or_insert(0) += 1;
        }
        Ok(())
    }).unwrap();
    let gb3_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let t0 = Instant::now();
    let g4 = d4_inner.group_count_utf8("route_id", None, 0..d4_inner.page_count(), &VixV4ScanOptions::default()).unwrap();
    let gb4_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(g3, g4);
    println!("Full-table GROUP BY route_id         : v3-merged={:7.2} ms | v4-merged={:6.2} ms | speedup={:5.1}x", gb3_ms, gb4_ms, gb3_ms / gb4_ms);

    println!("\nALL MERGED-FILE CORRECTNESS & PARITY ASSERTIONS PASSED!");
}
