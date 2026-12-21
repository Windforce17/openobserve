use std::{
    sync::Arc,
    time::Instant,
};

use arrow::{
    array::{ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray},
    buffer::{BooleanBuffer, MutableBuffer, NullBuffer, ScalarBuffer},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use vortex_index::{
    TIMESTAMP_COL_NAME,
    v4::{VixV4WriteOptions, VixV4Writer},
};

fn read_vm_hwm_kib() -> u64 {
    let Ok(text) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:")
            && let Some(num) = rest.split_whitespace().next()
            && let Ok(v) = num.parse::<u64>()
        {
            return v;
        }
    }
    0
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

fn run_wide_sparse(threads: usize) {
    // Exact scenario: 100 interleaved schemas x 10 distinct Int64 fields = 1,000 fields,
    // 64 pages x 8,192 rows = 524,288 rows, short _source (~110 B/row).
    const N_GROUPS: usize = 100;
    const COLS_PER_GROUP: usize = 10;
    const N_COLS: usize = N_GROUPS * COLS_PER_GROUP;
    const PAGE_ROWS: usize = 8_192;
    const PAGES: usize = 64;

    let mut fields = Vec::with_capacity(N_COLS + 1);
    fields.push(Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false));
    for c in 0..N_COLS {
        fields.push(Field::new(format!("c{c:04}"), DataType::Int64, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let opts = VixV4WriteOptions {
        encode_threads: threads,
        ..Default::default()
    };
    let mut writer = VixV4Writer::new(&schema, opts, false).unwrap();

    let t0 = Instant::now();
    let mut push_time = std::time::Duration::ZERO;
    let total_rows = PAGE_ROWS * PAGES;

    for p in 0..PAGES {
        let base_row = p * PAGE_ROWS;
        let ts: Vec<i64> = (0..PAGE_ROWS)
            .map(|r| 1_700_000_000_000_000 - (base_row + r) as i64)
            .collect();
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(N_COLS + 1);
        cols.push(Arc::new(Int64Array::from(ts)));
        for c in 0..N_COLS {
            let g = c / COLS_PER_GROUP;
            let mut vals = vec![0i64; PAGE_ROWS];
            let mut validity = MutableBuffer::new_null(PAGE_ROWS);
            let vslice = validity.as_slice_mut();
            let mut r = g;
            while r < PAGE_ROWS {
                vals[r] = ((base_row + r) as i64).wrapping_mul(31).wrapping_add(c as i64);
                arrow::util::bit_util::set_bit(vslice, r);
                r += N_GROUPS;
            }
            let nulls = NullBuffer::new(BooleanBuffer::new(validity.into(), 0, PAGE_ROWS));
            let arr = Int64Array::new(ScalarBuffer::from(vals), Some(nulls));
            cols.push(Arc::new(arr));
        }
        let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();
        let sources: Vec<String> = (0..PAGE_ROWS)
            .map(|r| {
                let g = r % N_GROUPS;
                format!(
                    r#"{{"g":{g},"r":{},"v0":{},"v1":{}}}"#,
                    base_row + r,
                    r * 3,
                    r * 7
                )
            })
            .collect();
        let src_arr = StringArray::from(sources);

        let tp = Instant::now();
        writer
            .push_batch_with_source_array(batch, &src_arr, None)
            .unwrap();
        push_time += tp.elapsed();
    }

    let tf = Instant::now();
    let fin = writer.finish().unwrap();
    let finish_time = tf.elapsed();
    let total_time = t0.elapsed();
    let bytes = fin.output.to_bytes().unwrap();
    let hwm_mib = read_vm_hwm_kib() as f64 / 1024.0;
    println!(
        "wide_sparse threads={threads} rows={total_rows} stripes={} cols_bytes={} src_bytes={} meta_bytes={} out_len={} fnv1a={:016x} push_ms={:.1} finish_ms={:.1} writer_ms={:.1} total_ms={:.1} peak_rss_mib={:.1}",
        fin.stripe_count,
        fin.cols_bytes,
        fin.source_bytes,
        fin.meta_bytes,
        bytes.len(),
        fnv1a_64(&bytes),
        push_time.as_secs_f64() * 1000.0,
        finish_time.as_secs_f64() * 1000.0,
        (push_time + finish_time).as_secs_f64() * 1000.0,
        total_time.as_secs_f64() * 1000.0,
        hwm_mib,
    );
}

fn run_narrow(threads: usize) {
    // 20-column APISIX-like table, 64 pages x 8,192 rows = 524,288 rows.
    const PAGE_ROWS: usize = 8_192;
    const PAGES: usize = 64;
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("status", DataType::Int64, true),
        Field::new("latency_ms", DataType::Float64, true),
        Field::new("bytes_sent", DataType::Int64, true),
        Field::new("upstream_ms", DataType::Float64, true),
        Field::new("ok", DataType::Boolean, true),
        Field::new("method", DataType::Utf8, true),
        Field::new("service", DataType::Utf8, true),
        Field::new("route", DataType::Utf8, true),
        Field::new("host", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, true),
        Field::new("az", DataType::Utf8, true),
        Field::new("pod", DataType::Utf8, true),
        Field::new("request_id", DataType::Utf8, true),
        Field::new("uri", DataType::Utf8, true),
        Field::new("user_agent", DataType::Utf8, true),
        Field::new("err_msg", DataType::Utf8, true),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("tenant", DataType::Utf8, true),
        Field::new("env", DataType::Utf8, true),
    ]));

    let methods = ["GET", "POST", "PUT", "DELETE"];
    let services = ["api-gw", "auth", "billing", "search", "ingest", "compact"];
    let regions = ["us-east-1", "us-west-2", "ap-southeast-1"];
    let opts = VixV4WriteOptions {
        encode_threads: threads,
        ..Default::default()
    };
    let mut writer = VixV4Writer::new(&schema, opts, false).unwrap();

    let t0 = Instant::now();
    let mut push_time = std::time::Duration::ZERO;
    for p in 0..PAGES {
        let base = p * PAGE_ROWS;
        let ts = Int64Array::from_iter_values((0..PAGE_ROWS).map(|r| 1_700_000_000_000_000 - (base + r) as i64));
        let status = Int64Array::from_iter_values((0..PAGE_ROWS).map(|r| if r % 50 == 0 { 500 } else { 200 }));
        let latency = Float64Array::from_iter_values((0..PAGE_ROWS).map(|r| ((r * 17) % 1000) as f64 * 0.125));
        let bytes_sent = Int64Array::from_iter_values((0..PAGE_ROWS).map(|r| ((r * 131) % 65536) as i64));
        let up_ms = Float64Array::from_iter_values((0..PAGE_ROWS).map(|r| ((r * 23) % 500) as f64 * 0.25));
        let ok = BooleanArray::from_iter((0..PAGE_ROWS).map(|r| Some(r % 50 != 0)));
        let method = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| methods[r % methods.len()]));
        let service = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| services[r % services.len()]));
        let route = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!("/v1/{}/items", services[r % services.len()])));
        let host = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!("node-{:02}.internal", r % 32)));
        let region = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| regions[r % regions.len()]));
        let az = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!("{}{}", regions[r % regions.len()], (b'a' + (r % 3) as u8) as char)));
        let pod = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!("pod-{:03}", r % 128)));
        let req_id = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!("req-{:016x}", (base + r) as u64 * 0x9e37_79b9_7f4a_7c15)));
        let uri = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!("/api/v1/resource/{}/detail?page={}", (base + r) % 4096, r % 10)));
        let ua = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| if r % 2 == 0 { "Mozilla/5.0 (Linux)" } else { "o2-client/1.4" }));
        let err_msg = StringArray::from_iter((0..PAGE_ROWS).map(|r| (r % 100 == 0).then_some("upstream timeout")));
        let trace_id = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!("tr-{:016x}", (base + r) as u64 ^ 0x55aa_55aa_1234_5678)));
        let tenant = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!("org-{:02}", r % 16)));
        let env = StringArray::from_iter_values((0..PAGE_ROWS).map(|_| "prod"));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(ts), Arc::new(status), Arc::new(latency), Arc::new(bytes_sent),
                Arc::new(up_ms), Arc::new(ok), Arc::new(method), Arc::new(service),
                Arc::new(route), Arc::new(host), Arc::new(region), Arc::new(az),
                Arc::new(pod), Arc::new(req_id), Arc::new(uri), Arc::new(ua),
                Arc::new(err_msg), Arc::new(trace_id), Arc::new(tenant), Arc::new(env),
            ],
        )
        .unwrap();
        let src = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| {
            format!(r#"{{"status":{},"svc":"{}","req":"req-{:016x}"}}"#, if r % 50 == 0 { 500 } else { 200 }, services[r % services.len()], (base + r) as u64)
        }));
        let tp = Instant::now();
        writer.push_batch_with_source_array(batch, &src, None).unwrap();
        push_time += tp.elapsed();
    }
    let tf = Instant::now();
    let fin = writer.finish().unwrap();
    let finish_time = tf.elapsed();
    let bytes = fin.output.to_bytes().unwrap();
    let hwm_mib = read_vm_hwm_kib() as f64 / 1024.0;
    println!(
        "narrow threads={threads} rows={} stripes={} cols_bytes={} src_bytes={} meta_bytes={} out_len={} fnv1a={:016x} push_ms={:.1} finish_ms={:.1} writer_ms={:.1} total_ms={:.1} peak_rss_mib={:.1}",
        PAGE_ROWS * PAGES,
        fin.stripe_count,
        fin.cols_bytes,
        fin.source_bytes,
        fin.meta_bytes,
        bytes.len(),
        fnv1a_64(&bytes),
        push_time.as_secs_f64() * 1000.0,
        finish_time.as_secs_f64() * 1000.0,
        (push_time + finish_time).as_secs_f64() * 1000.0,
        t0.elapsed().as_secs_f64() * 1000.0,
        hwm_mib,
    );
}

fn run_wide_dense(threads: usize) {
    // 500 incompressible dense Float64 columns, 16 pages x 8,192 rows = 131,072 rows
    // (~500 MiB raw + incompressible Plain pages -> tests stripe_max_encoded_bytes guardrail!).
    const N_COLS: usize = 500;
    const PAGE_ROWS: usize = 8_192;
    const PAGES: usize = 16;

    let mut fields = Vec::with_capacity(N_COLS + 1);
    fields.push(Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false));
    for c in 0..N_COLS {
        fields.push(Field::new(format!("f{c:03}"), DataType::Float64, false));
    }
    let schema = Arc::new(Schema::new(fields));

    let tmp_dir = tempfile::tempdir().unwrap();
    let opts = VixV4WriteOptions {
        encode_threads: threads,
        spool_dir: Some(tmp_dir.path().to_path_buf()),
        ..Default::default()
    };
    let mut writer = VixV4Writer::new(&schema, opts, false).unwrap();

    let t0 = Instant::now();
    let mut push_time = std::time::Duration::ZERO;
    let mut state: u64 = 0x1234_5678_9abc_def0;
    for p in 0..PAGES {
        let base = p * PAGE_ROWS;
        let ts = Int64Array::from_iter_values((0..PAGE_ROWS).map(|r| 1_700_000_000_000_000 - (base + r) as i64));
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(N_COLS + 1);
        cols.push(Arc::new(ts));
        for _ in 0..N_COLS {
            let mut vals = Vec::with_capacity(PAGE_ROWS);
            for _ in 0..PAGE_ROWS {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                vals.push(f64::from_bits((state & 0x000f_ffff_ffff_ffff) | 0x3ff0_0000_0000_0000));
            }
            cols.push(Arc::new(Float64Array::from(vals)));
        }
        let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();
        let src = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!(r#"{{"r":{}}}"#, base + r)));
        let tp = Instant::now();
        writer.push_batch_with_source_array(batch, &src, None).unwrap();
        push_time += tp.elapsed();
    }
    let tf = Instant::now();
    let fin = writer.finish().unwrap();
    let finish_time = tf.elapsed();
    let hwm_mib = read_vm_hwm_kib() as f64 / 1024.0;
    println!(
        "wide_dense threads={threads} rows={} stripes={} cols_bytes={} src_bytes={} meta_bytes={} out_len={} push_ms={:.1} finish_ms={:.1} writer_ms={:.1} total_ms={:.1} peak_rss_mib={:.1}",
        PAGE_ROWS * PAGES,
        fin.stripe_count,
        fin.cols_bytes,
        fin.source_bytes,
        fin.meta_bytes,
        fin.output.len(),
        push_time.as_secs_f64() * 1000.0,
        finish_time.as_secs_f64() * 1000.0,
        (push_time + finish_time).as_secs_f64() * 1000.0,
        t0.elapsed().as_secs_f64() * 1000.0,
        hwm_mib,
    );
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map(String::as_str).unwrap_or("wide_sparse");
    let threads: usize = args
        .get(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(4);
    match mode {
        "wide_sparse" => run_wide_sparse(threads),
        "narrow" => run_narrow(threads),
        "wide_dense" => run_wide_dense(threads),
        other => panic!("unknown mode {other}"),
    }
}
