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
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use vortex_index::{
    BoundValue, ColumnBound, SOURCE_COL_NAME, TIMESTAMP_COL_NAME, VixDocs, VixDocsV4,
    VixRangeSource, VixV4ScanOptions, VixV4StrPredicate, VixV4WriteOptions, VixV4Writer,
    VixWriter, VixWriterOptions,
};

/// File-backed ranged source with optional simulated S3 RTT delay per fetch wave.
struct SimObjectStore {
    data: Bytes,
    rtt: Duration,
    fetches: AtomicUsize,
    bytes: AtomicUsize,
}

impl SimObjectStore {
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

impl VixRangeSource for SimObjectStore {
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
        let slice = self.data.slice(range.start as usize..range.end as usize);
        futures::future::ready(Ok(slice)).boxed()
    }

    fn fetch_many_sparse(
        &self,
        ranges: Vec<Range<u64>>,
        max_gap: u64,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        // Coalesce ranges within max_gap into physical requests; all requests in ONE
        // batch run in parallel (= 1 RTT wave!).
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

fn load_apisix_batch(path: &str, max_rows: usize) -> (RecordBatch, Vec<String>) {
    let f = File::open(path).expect("open apisix ndjson");
    let mut ts = Vec::with_capacity(max_rows);
    let mut status = Vec::with_capacity(max_rows);
    let mut latency = Vec::with_capacity(max_rows);
    let mut client_ip = Vec::with_capacity(max_rows);
    let mut user_id = Vec::with_capacity(max_rows);
    let mut route_id = Vec::with_capacity(max_rows);
    let mut method = Vec::with_capacity(max_rows);
    let mut country = Vec::with_capacity(max_rows);
    let mut uri = Vec::with_capacity(max_rows);
    let mut body = Vec::with_capacity(max_rows);
    let mut trace_id = Vec::with_capacity(max_rows);
    let mut sources = Vec::with_capacity(max_rows);

    for line in BufReader::new(f).lines().take(max_rows) {
        let line = line.unwrap();
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        ts.push(v["_timestamp"].as_i64().unwrap_or(0));
        status.push(v["response.status"].as_i64().unwrap_or(200));
        latency.push(v["latency"].as_f64().unwrap_or(0.0));
        client_ip.push(v["client_ip"].as_str().unwrap_or("").to_string());
        user_id.push(v["user_id"].as_str().unwrap_or("").to_string());
        route_id.push(v["route_id"].as_str().unwrap_or("").to_string());
        method.push(v["request.method"].as_str().unwrap_or("").to_string());
        country.push(
            v["request.headers.x_amzn_waf_client_country"]
                .as_str()
                .unwrap_or("")
                .to_string(),
        );
        uri.push(v["request.uri"].as_str().unwrap_or("").to_string());
        body.push(v["request.body"].as_str().unwrap_or("").to_string());
        trace_id.push(
            v["request.headers.x_amzn_trace_id"]
                .as_str()
                .unwrap_or("")
                .to_string(),
        );
        sources.push(line);
    }

    // Sort DESC by `_timestamp` to match real OpenObserve storage order!
    let mut order: Vec<usize> = (0..ts.len()).collect();
    order.sort_unstable_by(|&a, &b| ts[b].cmp(&ts[a]));
    let reorder_i64 = |v: Vec<i64>| -> Vec<i64> { order.iter().map(|&i| v[i]).collect() };
    let reorder_f64 = |v: Vec<f64>| -> Vec<f64> { order.iter().map(|&i| v[i]).collect() };
    let reorder_str = |v: Vec<String>| -> Vec<String> { order.iter().map(|&i| v[i].clone()).collect() };

    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("response.status", DataType::Int64, true),
        Field::new("latency", DataType::Float64, true),
        Field::new("client_ip", DataType::Utf8, true),
        Field::new("user_id", DataType::Utf8, true),
        Field::new("route_id", DataType::Utf8, true),
        Field::new("request.method", DataType::Utf8, true),
        Field::new("country", DataType::Utf8, true),
        Field::new("request.uri", DataType::Utf8, true),
        Field::new("request.body", DataType::Utf8, true),
        Field::new("trace_id", DataType::Utf8, true),
    ]));

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(reorder_i64(ts))),
            Arc::new(Int64Array::from(reorder_i64(status))),
            Arc::new(Float64Array::from(reorder_f64(latency))),
            Arc::new(StringArray::from(reorder_str(client_ip))),
            Arc::new(StringArray::from(reorder_str(user_id))),
            Arc::new(StringArray::from(reorder_str(route_id))),
            Arc::new(StringArray::from(reorder_str(method))),
            Arc::new(StringArray::from(reorder_str(country))),
            Arc::new(StringArray::from(reorder_str(uri))),
            Arc::new(StringArray::from(reorder_str(body))),
            Arc::new(StringArray::from(reorder_str(trace_id))),
        ],
    )
    .unwrap();
    let sources = reorder_str(sources);
    (batch, sources)
}

fn main() {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/v4-bench-data/apisix_163k.ndjson".into());
    let max_rows: usize = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(163_840);

    let t_load = Instant::now();
    let (batch, sources) = load_apisix_batch(&path, max_rows);
    let n = batch.num_rows();
    let raw_src_bytes: usize = sources.iter().map(|s| s.len()).sum();
    println!(
        "Loaded {} rows ({:.1} MiB raw JSON) in {:.2}s\n",
        n,
        raw_src_bytes as f64 / 1048576.0,
        t_load.elapsed().as_secs_f64()
    );

    // 1. Write v3 `.vix` (data-only, index off, exact prod L0/data-object encoding: BtrBlocks compact)
    let t_w3 = Instant::now();
    let mut w3_opts = VixWriterOptions::default();
    w3_opts.index_enabled = false;
    let mut w3 = VixWriter::new(&batch.schema(), w3_opts, false);
    for start in (0..n).step_by(8192) {
        let len = (n - start).min(8192);
        let src_arr = StringArray::from(sources[start..start + len].to_vec());
        w3.push_batch_with_source(&batch.slice(start, len), &src_arr, None)
            .unwrap();
    }
    let (v3_out, _v3_idx) = w3.finish().unwrap();
    let v3_bytes = Bytes::from(v3_out);
    let w3_ms = t_w3.elapsed().as_secs_f64() * 1000.0;

    // 2. Write v4 `.vix` (`cols_v4` BitPacker4x + zstd-1 + `source_v4` 64-row zstd-1+dict64k + `meta_v4`)
    let t_w4 = Instant::now();
    let mut w4 = VixV4Writer::new(&batch.schema(), VixV4WriteOptions::default(), false).unwrap();
    for start in (0..n).step_by(8192) {
        let len = (n - start).min(8192);
        w4.push_batch(batch.slice(start, len), sources[start..start + len].to_vec(), None)
            .unwrap();
    }
    let v4_fin = w4.finish().unwrap();
    let v4_bytes = Bytes::from(v4_fin.output.to_bytes().unwrap());
    let w4_ms = t_w4.elapsed().as_secs_f64() * 1000.0;

    println!("=== WRITE & STORAGE ===");
    println!(
        "v3 (.vix Vortex compact) : size={:6.2} MiB ({:5.2}x) | write={:7.1} ms",
        v3_bytes.len() as f64 / 1048576.0,
        raw_src_bytes as f64 / v3_bytes.len() as f64,
        w3_ms
    );
    println!(
        "v4 (.vix cols+src64+meta): size={:6.2} MiB ({:5.2}x) | write={:7.1} ms (cols={:.2}MiB, src={:.2}MiB, meta={:.1}KiB) | write speedup={:.2}x",
        v4_bytes.len() as f64 / 1048576.0,
        raw_src_bytes as f64 / v4_bytes.len() as f64,
        w4_ms,
        v4_fin.cols_bytes as f64 / 1048576.0,
        v4_fin.source_bytes as f64 / 1048576.0,
        v4_fin.meta_bytes as f64 / 1024.0,
        w3_ms / w4_ms
    );

    // 3. Cold Ranged Open (simulated 40ms S3 RTT)
    let rtt = Duration::from_millis(40);
    let s3_v3 = SimObjectStore::new(v3_bytes.clone(), rtt);
    let t0 = Instant::now();
    let d3_cold = VixDocs::open_ranged(Arc::clone(&s3_v3) as Arc<dyn VixRangeSource>).unwrap();
    let open3_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let (open3_f, open3_b) = s3_v3.stats();

    let s3_v4 = SimObjectStore::new(v4_bytes.clone(), rtt);
    let t0 = Instant::now();
    let d4_cold = VixDocsV4::open_ranged(Arc::clone(&s3_v4) as Arc<dyn VixRangeSource>).unwrap();
    let open4_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let (open4_f, open4_b) = s3_v4.stats();
    println!("\n=== COLD RANGED OPEN (40ms S3 RTT) ===");
    println!("v3 open_ranged: {:6.1} ms | RTTs={} | bytes={:.1} KiB", open3_ms, open3_f, open3_b as f64 / 1024.0);
    println!("v4 open_ranged: {:6.1} ms | RTTs={} | bytes={:.1} KiB | speedup={:.2}x", open4_ms, open4_f, open4_b as f64 / 1024.0, open3_ms / open4_ms);

    // Warm in-memory handles for compute/local-cache benchmarks
    let d3 = VixDocs::open(v3_bytes.clone()).unwrap();
    let d4 = VixDocsV4::open(v4_bytes.clone()).unwrap();
    let scan_opts = VixV4ScanOptions::default();

    // 4. Q_PT_100: 100 scattered random SELECT * (_source) point reads (warm AND simulated 40ms S3)
    let stride = n / 100;
    let pt_ids: Vec<u64> = (0..100).map(|k| (k * stride + (k * 7) % stride) as u64).collect();

    let t0 = Instant::now();
    let b3 = d3
        .read_docs(Some(&[SOURCE_COL_NAME.to_string()]), Some(pt_ids.clone()), None)
        .unwrap();
    let pt3_warm_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let v3_pt_strs: Vec<String> = b3
        .iter()
        .flat_map(|b| {
            let arr = b.column(0);
            (0..arr.len()).map(move |i| {
                if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
                    a.value(i).to_string()
                } else if let Some(a) = arr.as_any().downcast_ref::<arrow::array::StringViewArray>() {
                    a.value(i).to_string()
                } else {
                    panic!("unexpected _source array type {:?}", arr.data_type())
                }
            })
        })
        .collect();

    let t0 = Instant::now();
    let v4_pt_strs = d4.read_source_rows(&pt_ids, &scan_opts).unwrap();
    let pt4_warm_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(v3_pt_strs, v4_pt_strs, "100-row _source point read parity mismatch!");

    // Simulated 40ms S3 cold point read (after open)
    s3_v3.reset();
    let t0 = Instant::now();
    let _ = d3_cold
        .read_docs(Some(&[SOURCE_COL_NAME.to_string()]), Some(pt_ids.clone()), None)
        .unwrap();
    let pt3_s3_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let (pt3_f, pt3_b) = s3_v3.stats();

    s3_v4.reset();
    let t0 = Instant::now();
    let v4_s3_strs = d4_cold.read_source_rows(&pt_ids, &scan_opts).unwrap();
    let pt4_s3_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let (pt4_f, pt4_b) = s3_v4.stats();
    assert_eq!(v3_pt_strs, v4_s3_strs);

    println!("\n=== Q_PT_100: 100 SCATTERED SELECT * (_source) POINT READS ===");
    println!("Warm  v3={:7.2} ms | v4={:6.2} ms | speedup={:6.1}x", pt3_warm_ms, pt4_warm_ms, pt3_warm_ms / pt4_warm_ms);
    println!("S340m v3={:7.2} ms ({} RTTs, {:.2} MiB) | v4={:6.2} ms ({} RTTs, {:.2} MiB) | speedup={:5.1}x | bytes={:.1}x less",
        pt3_s3_ms, pt3_f, pt3_b as f64 / 1048576.0,
        pt4_s3_ms, pt4_f, pt4_b as f64 / 1048576.0,
        pt3_s3_ms / pt4_s3_ms,
        pt3_b as f64 / pt4_b.max(1) as f64
    );

    // 5. Q_STR_BODY: Random UNINDEXED str_match(request.body, 'RARE_NEEDLE_XYZ_') + project 6 cols!
    let proj6_owned = vec![
        TIMESTAMP_COL_NAME.to_string(),
        "client_ip".to_string(),
        "route_id".to_string(),
        "request.uri".to_string(),
        "response.status".to_string(),
        "latency".to_string(),
        "request.body".to_string(),
    ];
    let t0 = Instant::now();
    let mut v3_body_hits = 0usize;
    d3.scan_docs_selection_opts(Some(&proj6_owned), None, None, &[], None, 8, &mut |b| {
        let arr = b.column(6);
        let finder = memchr::memmem::Finder::new(b"RARE_NEEDLE_XYZ_");
        if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
            for i in 0..a.len() {
                if a.is_valid(i) && finder.find(a.value(i).as_bytes()).is_some() {
                    v3_body_hits += 1;
                }
            }
        } else if let Some(a) = arr.as_any().downcast_ref::<arrow::array::StringViewArray>() {
            for i in 0..a.len() {
                if a.is_valid(i) && finder.find(a.value(i).as_bytes()).is_some() {
                    v3_body_hits += 1;
                }
            }
        }
        Ok(())
    })
    .unwrap();
    let str3_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let proj6_refs = [
        TIMESTAMP_COL_NAME,
        "client_ip",
        "route_id",
        "request.uri",
        "response.status",
        "latency",
    ];
    let t0 = Instant::now();
    let mut v4_body_hits = 0usize;
    d4.scan_page_range(
        0..d4.page_count(),
        &proj6_refs,
        None,
        None,
        &[],
        &[VixV4StrPredicate::substring(
            "request.body",
            "RARE_NEEDLE_XYZ_",
            false,
        )],
        &scan_opts,
        &mut |b| {
            v4_body_hits += b.num_rows();
            Ok(())
        },
    )
    .unwrap();
    let str4_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(v3_body_hits, v4_body_hits, "str_match hit count parity!");

    // With LIMIT 50 early stop!
    let t0 = Instant::now();
    let mut v4_lim_hits = 0usize;
    d4.scan_page_range(
        0..d4.page_count(),
        &proj6_refs,
        None,
        None,
        &[],
        &[VixV4StrPredicate::substring(
            "request.body",
            "RARE_NEEDLE_XYZ_",
            false,
        )],
        &VixV4ScanOptions {
            limit: Some(50),
            ..Default::default()
        },
        &mut |b| {
            v4_lim_hits += b.num_rows();
            Ok(())
        },
    )
    .unwrap();
    let str4_lim_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(v4_lim_hits, 50);

    println!("\n=== Q_STR_BODY: UNINDEXED str_match(request.body, 'RARE_NEEDLE_XYZ_') ===");
    println!("All hits ({v4_body_hits}): v3={:7.2} ms | v4 SIMD+late={:6.2} ms | speedup={:5.1}x", str3_ms, str4_ms, str3_ms / str4_ms);
    println!("LIMIT 50     : v3={:7.2} ms | v4 SIMD+stop={:6.2} ms | speedup={:5.1}x", str3_ms, str4_lim_ms, str3_ms / str4_lim_ms);

    // 5b. Q_STR_BODY_SELECT_STAR: Unindexed str_match(request.body, 'RARE_NEEDLE_XYZ_') + SELECT _source (LIMIT 50)!
    // In v3, scanning `_source` + `request.body` decodes the full `_source` column; in v4, SIMD pre-filter
    // finds the first 50 rows on `request.body` and late-materializes ONLY their 64-row `_source` micro-blocks!
    let proj_star_owned = vec![SOURCE_COL_NAME.to_string(), "request.body".to_string()];
    let t0 = Instant::now();
    let mut v3_star_hits = Vec::new();
    d3.scan_docs_selection_opts(Some(&proj_star_owned), None, None, &[], None, 8, &mut |b| {
        let src_arr = b.column(0);
        let body_arr = b.column(1);
        let finder = memchr::memmem::Finder::new(b"RARE_NEEDLE_XYZ_");
        for i in 0..b.num_rows() {
            let body_s = if let Some(a) = body_arr.as_any().downcast_ref::<StringArray>() {
                a.is_valid(i).then(|| a.value(i))
            } else if let Some(a) = body_arr.as_any().downcast_ref::<arrow::array::StringViewArray>() {
                a.is_valid(i).then(|| a.value(i))
            } else {
                None
            };
            if let Some(bs) = body_s
                && finder.find(bs.as_bytes()).is_some()
            {
                let s = if let Some(a) = src_arr.as_any().downcast_ref::<StringArray>() {
                    a.value(i).to_string()
                } else if let Some(a) = src_arr.as_any().downcast_ref::<arrow::array::StringViewArray>() {
                    a.value(i).to_string()
                } else {
                    String::new()
                };
                v3_star_hits.push(s);
            }
        }
        Ok(())
    })
    .unwrap();
    let star3_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let t0 = Instant::now();
    let mut v4_star_hits = Vec::new();
    d4.scan_page_range(
        0..d4.page_count(),
        &[SOURCE_COL_NAME],
        None,
        None,
        &[],
        &[VixV4StrPredicate::substring(
            "request.body",
            "RARE_NEEDLE_XYZ_",
            false,
        )],
        &VixV4ScanOptions {
            limit: Some(50),
            ..Default::default()
        },
        &mut |b| {
            let a = b
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringViewArray>()
                .unwrap();
            for i in 0..a.len() {
                v4_star_hits.push(a.value(i).to_string());
            }
            Ok(())
        },
    )
    .unwrap();
    let star4_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(v4_star_hits.len(), 50);
    assert_eq!(&v3_star_hits[..50], &v4_star_hits[..]);
    println!("\n=== Q_STR_STAR_50: UNINDEXED SELECT * WHERE str_match(request.body) LIMIT 50 ===");
    println!(
        "v3 (full _source+body)={:7.2} ms | v4 (SIMD+late 64-row _source)={:6.2} ms | speedup={:5.1}x",
        star3_ms,
        star4_ms,
        star3_ms / star4_ms
    );

    // 6. Q_HIST_1M: Full-table numeric scan (_timestamp + response.status + latency)
    let proj_num_owned = vec![
        TIMESTAMP_COL_NAME.to_string(),
        "response.status".to_string(),
        "latency".to_string(),
    ];
    let t0 = Instant::now();
    let (mut c3, mut e3, mut sum3) = (0u64, 0u64, 0.0f64);
    d3.scan_docs_selection_opts(Some(&proj_num_owned), None, None, &[], None, 8, &mut |b| {
        let st = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let lat = b.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        c3 += b.num_rows() as u64;
        for i in 0..b.num_rows() {
            if st.value(i) >= 500 {
                e3 += 1;
            }
            sum3 += lat.value(i);
        }
        Ok(())
    })
    .unwrap();
    let num3_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let t0 = Instant::now();
    let (mut c4, mut e4, mut sum4) = (0u64, 0u64, 0.0f64);
    d4.scan_page_range(
        0..d4.page_count(),
        &[TIMESTAMP_COL_NAME, "response.status", "latency"],
        None,
        None,
        &[],
        &[],
        &scan_opts,
        &mut |b| {
            let st = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            let lat = b.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
            c4 += b.num_rows() as u64;
            for i in 0..b.num_rows() {
                if st.value(i) >= 500 {
                    e4 += 1;
                }
                sum4 += lat.value(i);
            }
            Ok(())
        },
    )
    .unwrap();
    let num4_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!((c3, e3), (c4, e4));
    assert!((sum3 - sum4).abs() < 1e-3);
    println!("\n=== Q_HIST_1M: FULL-TABLE NUMERIC SCAN (_timestamp + status + latency) ===");
    println!("v3 (Vortex Pco)={:7.2} ms | v4 (BitPacker4x+par)={:6.2} ms | speedup={:5.1}x", num3_ms, num4_ms, num3_ms / num4_ms);

    // 7. Q_GROUPBY: Full-table GROUP BY route_id (v3 decode vs v4 dict-domain direct agg!)
    let t0 = Instant::now();
    let mut g3: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    d3.scan_docs_selection_opts(Some(&["route_id".to_string()]), None, None, &[], None, 8, &mut |b| {
        let arr = b.column(0);
        if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
            for i in 0..a.len() {
                if a.is_valid(i) {
                    *g3.entry(a.value(i).to_string()).or_insert(0) += 1;
                }
            }
        } else if let Some(a) = arr.as_any().downcast_ref::<arrow::array::StringViewArray>() {
            for i in 0..a.len() {
                if a.is_valid(i) {
                    *g3.entry(a.value(i).to_string()).or_insert(0) += 1;
                }
            }
        }
        Ok(())
    })
    .unwrap();
    let gb3_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let t0 = Instant::now();
    let g4 = d4.group_count_utf8("route_id", None, 0..d4.page_count(), &scan_opts).unwrap();
    let gb4_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(g3, g4, "GROUP BY route_id parity mismatch!");
    println!("\n=== Q_GROUPBY: FULL-TABLE GROUP BY route_id (120 groups) ===");
    println!("v3 (Vortex->Arrow)={:7.2} ms | v4 (Dict-domain par)={:6.2} ms | speedup={:5.1}x", gb3_ms, gb4_ms, gb3_ms / gb4_ms);

    // 8. Check also: `VixDocs::open` seamless v4 dispatch parity!
    let d4_via_vixdocs = VixDocs::open(v4_bytes.clone()).unwrap();
    assert!(d4_via_vixdocs.as_v4().is_some());
    let eq_cnt = d4_via_vixdocs
        .eq_string_count("route_id", "route_0000", None)
        .unwrap()
        .unwrap();
    assert_eq!(eq_cnt, *g4.get("route_0000").unwrap_or(&0));

    // 9. Q_FILTER_AGG: response.status >= 500 AND latency > 2000.0 -> GROUP BY client_ip
    let bounds = vec![
        ColumnBound {
            column: "response.status".into(),
            min: Some((BoundValue::I64(500), true)),
            max: None,
        },
        ColumnBound {
            column: "latency".into(),
            min: Some((BoundValue::F64(2000.0), false)),
            max: None,
        },
    ];
    let proj_fa_owned = vec![
        "response.status".to_string(),
        "latency".to_string(),
        "client_ip".to_string(),
    ];
    let t0 = Instant::now();
    let mut fa3 = 0usize;
    d3.scan_docs_selection_opts(Some(&proj_fa_owned), None, None, &bounds, None, 8, &mut |b| {
        let st = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let lat = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..b.num_rows() {
            if st.value(i) >= 500 && lat.value(i) > 2000.0 {
                fa3 += 1;
            }
        }
        Ok(())
    })
    .unwrap();
    let fa3_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let t0 = Instant::now();
    let mut fa4 = 0usize;
    d4.scan_page_range(
        0..d4.page_count(),
        &["response.status", "latency", "client_ip"],
        None,
        None,
        &bounds,
        &[],
        &scan_opts,
        &mut |b| {
            let st = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let lat = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..b.num_rows() {
                if st.value(i) >= 500 && lat.value(i) > 2000.0 {
                    fa4 += 1;
                }
            }
            Ok(())
        },
    )
    .unwrap();
    let fa4_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(fa3, fa4, "Q_FILTER_AGG parity mismatch!");
    println!("\n=== Q_FILTER_AGG: status>=500 AND latency>2000 ({fa4} rows) ===");
    println!(
        "v3={:7.2} ms | v4={:6.2} ms | speedup={:5.1}x",
        fa3_ms,
        fa4_ms,
        fa3_ms / fa4_ms
    );

    // 10. Zero-decode passthrough merge (4x copies of v4 -> 655,360 rows / 1.72 GiB raw JSON)
    let t0 = Instant::now();
    let inputs: Vec<VixDocsV4> = (0..4)
        .map(|_| VixDocsV4::open(v4_bytes.clone()).unwrap())
        .collect();
    let merged = vortex_index::merge_v4_passthrough(&inputs, None).unwrap();
    let merged_bytes = merged.output.to_bytes().unwrap();
    let merge_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let merged_raw_mb = (raw_src_bytes * 4) as f64 / 1048576.0;
    println!("\n=== COMPACTION: ZERO-DECODE PASSTHROUGH MERGE (4x = 655,360 rows, {:.0} MiB raw) ===", merged_raw_mb);
    println!(
        "v4 merge_v4_passthrough: {:6.2} ms | out={:.2} MiB | throughput={:.0} MiB/s raw ({:.0} MiB/s compressed) | vs re-encode={:.1}x",
        merge_ms,
        merged_bytes.len() as f64 / 1048576.0,
        merged_raw_mb / (merge_ms / 1000.0),
        (merged_bytes.len() as f64 / 1048576.0) / (merge_ms / 1000.0),
        (w4_ms * 4.0) / merge_ms
    );

    println!("\nALL PARITY ASSERTIONS PASSED!");
}
