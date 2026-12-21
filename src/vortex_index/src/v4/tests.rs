// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use arrow::{
    array::{
        Array, BooleanArray, Float64Array, Int64Array, StringArray, StringViewArray, UInt64Array,
    },
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};

use super::*;
use crate::{
    VixError,
    docs::{BoundValue, ColumnBound},
    source::VixRangeSource,
    writer::{SOURCE_COL_NAME, TIMESTAMP_COL_NAME},
};

/// Counting range source to prove 1-RTT fat-tail open & bounded ranged IO.
struct CountingRangeSource {
    data: Bytes,
    fetches: AtomicUsize,
    bytes: AtomicUsize,
}

impl CountingRangeSource {
    fn new(data: Bytes) -> Arc<Self> {
        Arc::new(Self {
            data,
            fetches: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
        })
    }

    fn fetches(&self) -> usize {
        self.fetches.load(Ordering::Relaxed)
    }

    fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
}

impl VixRangeSource for CountingRangeSource {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }

    fn fetch(&self, range: std::ops::Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        self.bytes
            .fetch_add((range.end - range.start) as usize, Ordering::Relaxed);
        futures::future::ready(Ok(self
            .data
            .slice(range.start as usize..range.end as usize)))
        .boxed()
    }

    fn fetch_many_sparse(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
        _max_gap: u64,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        let mut out = Vec::with_capacity(ranges.len());
        for r in ranges {
            self.bytes
                .fetch_add((r.end - r.start) as usize, Ordering::Relaxed);
            out.push(self.data.slice(r.start as usize..r.end as usize));
        }
        futures::future::ready(Ok(out)).boxed()
    }
}

fn sample_batch(n: usize, base_ts: i64, include_extra_col: bool) -> (RecordBatch, Vec<String>) {
    let mut fields = vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("status", DataType::Int64, true),
        Field::new("bytes", DataType::UInt64, true),
        Field::new("latency", DataType::Float64, true),
        Field::new("ok", DataType::Boolean, true),
        Field::new("route_id", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
        Field::new("sparse_tag", DataType::Utf8, true),
    ];
    if include_extra_col {
        fields.push(Field::new("extra_dyn", DataType::Utf8, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let ts: Vec<i64> = (0..n).map(|i| base_ts - (i as i64) * 1000).collect();
    let status: Vec<Option<i64>> = (0..n)
        .map(|i| {
            if i % 97 == 0 {
                None
            } else if i % 50 == 0 {
                Some(500)
            } else if i % 10 == 0 {
                Some(404)
            } else {
                Some(200)
            }
        })
        .collect();
    let bytes: Vec<Option<u64>> = (0..n).map(|i| Some((i as u64 * 13) % 65536)).collect();
    let latency: Vec<Option<f64>> = (0..n)
        .map(|i| {
            if i % 113 == 0 {
                None
            } else {
                Some((i % 3000) as f64 * 1.25)
            }
        })
        .collect();
    let ok: Vec<Option<bool>> = (0..n).map(|i| Some(i % 50 != 0)).collect();
    let routes: Vec<Option<String>> = (0..n)
        .map(|i| Some(format!("route_{:02}", i % 16)))
        .collect();
    let bodies: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i % 500 == 123 {
                Some(format!("payload_unique_{i}_NEEDLE_TOKEN_ALPHA_end"))
            } else {
                Some(format!("normal_request_id_{i:08x}_host_{}", i % 31))
            }
        })
        .collect();
    let sparse: Vec<Option<String>> = (0..n)
        .map(|i| (i % 100 == 7).then(|| format!("rare_tag_{}", i / 100)))
        .collect();

    let mut cols: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(ts.clone())),
        Arc::new(Int64Array::from(status)),
        Arc::new(UInt64Array::from(bytes)),
        Arc::new(Float64Array::from(latency)),
        Arc::new(BooleanArray::from(ok)),
        Arc::new(StringArray::from(routes)),
        Arc::new(StringArray::from(bodies)),
        Arc::new(StringArray::from(sparse)),
    ];
    if include_extra_col {
        let extra: Vec<Option<String>> = (0..n)
            .map(|i| (i % 5 == 0).then(|| format!("dyn_val_{}", i % 7)))
            .collect();
        cols.push(Arc::new(StringArray::from(extra)));
    }
    let sources: Vec<String> = (0..n)
        .map(|i| {
            format!(
                "{{\"_timestamp\":{},\"route_id\":\"route_{:02}\",\"seq\":{},\"pad\":\"aaaaaaaaaaaaaaaaaaaa\"}}",
                ts[i],
                i % 16,
                i
            )
        })
        .collect();
    (RecordBatch::try_new(schema, cols).unwrap(), sources)
}

#[test]
fn v4_roundtrip_all_codecs_ranged_1rtt_simd_and_dict_agg() {
    let n = 20_000usize; // 3 pages (8192 + 8192 + 3616), 313 source micro-blocks
    let (batch, sources) = sample_batch(n, 1_796_085_600_000_000, false);

    let opts = VixV4WriteOptions {
        page_rows: 8192,
        source_block_rows: 64,
        stripe_pages: 2, // force 2 stripes to verify multi-stripe dict + stripe splitting!
        ..Default::default()
    };
    let mut writer = VixV4Writer::new(&batch.schema(), opts, false).unwrap();
    writer.push_batch(batch.clone(), sources.clone(), None).unwrap();
    let finished = writer.finish().unwrap();
    assert_eq!(finished.row_count, n as u64);
    assert_eq!(finished.stripe_count, 2);

    let bytes = Bytes::from(finished.output.to_bytes().unwrap());
    let src = CountingRangeSource::new(bytes);

    // 1. Verify 1-RTT fat-tail open!
    let docs = VixDocsV4::open_ranged(Arc::clone(&src) as Arc<dyn VixRangeSource>).unwrap();
    assert_eq!(src.fetches(), 1, "v4 open_ranged must finish in 1 RTT!");
    assert_eq!(docs.row_count(), n as u64);
    assert_eq!(docs.stripe_count(), 2);
    assert_eq!(docs.page_count(), 3);

    // 2. Verify exact row-by-row roundtrip across all columns + `_source`!
    let proj = [
        TIMESTAMP_COL_NAME,
        "status",
        "bytes",
        "latency",
        "ok",
        "route_id",
        "body",
        "sparse_tag",
        SOURCE_COL_NAME,
    ];
    let mut out_batches = Vec::new();
    docs.scan_page_range(
        0..docs.page_count(),
        &proj,
        None,
        None,
        &[],
        &[],
        &VixV4ScanOptions::default(),
        &mut |b| {
            out_batches.push(b);
            Ok(())
        },
    )
    .unwrap();
    let total_rows: usize = out_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, n);

    let mut row_cursor = 0usize;
    let orig_ts = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let orig_st = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let orig_sp = batch
        .column(7)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    for b in &out_batches {
        let b_ts = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let b_st = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let b_sp = b.column(7).as_any().downcast_ref::<StringViewArray>().unwrap();
        let b_src = b.column(8).as_any().downcast_ref::<StringViewArray>().unwrap();
        for i in 0..b.num_rows() {
            assert_eq!(b_ts.value(i), orig_ts.value(row_cursor));
            assert_eq!(b_st.is_null(i), orig_st.is_null(row_cursor));
            if !b_st.is_null(i) {
                assert_eq!(b_st.value(i), orig_st.value(row_cursor));
            }
            assert_eq!(b_sp.is_null(i), orig_sp.is_null(row_cursor));
            if !b_sp.is_null(i) {
                assert_eq!(b_sp.value(i), orig_sp.value(row_cursor));
            }
            assert_eq!(b_src.value(i), sources[row_cursor]);
            row_cursor += 1;
        }
    }

    // 3. Verify random scattered point reads via 64-row `source_v4` micro-blocks!
    let pt_ids: Vec<u64> = vec![0, 63, 64, 500, 8191, 8192, 16384, 19999];
    let bytes_before_pt = src.bytes();
    let pt_rows = docs
        .read_source_rows(&pt_ids, &VixV4ScanOptions::default())
        .unwrap();
    assert!(src.bytes() >= bytes_before_pt);
    for (&id, got) in pt_ids.iter().zip(&pt_rows) {
        assert_eq!(got, &sources[id as usize]);
    }

    // 4. Verify whole-page SIMD substring pre-filter (`str_match` without Arrow construction)!
    let hits = docs
        .eval_str_predicate_rows(
            &VixV4StrPredicate::substring("body", "NEEDLE_TOKEN_ALPHA", false),
            0..docs.page_count(),
            None,
            &VixV4ScanOptions::default(),
        )
        .unwrap();
    let expected_hits: Vec<u64> = (0..n as u64).filter(|&i| i % 500 == 123).collect();
    assert_eq!(hits, expected_hits);

    // Case-insensitive match
    let hits_ci = docs
        .eval_str_predicate_rows(
            &VixV4StrPredicate::substring("body", "needle_token_alpha", true),
            0..docs.page_count(),
            None,
            &VixV4ScanOptions::default(),
        )
        .unwrap();
    assert_eq!(hits_ci, expected_hits);

    // 5. Verify direct dictionary-domain GROUP BY without string expansion!
    let groups = docs
        .group_count_utf8("route_id", None, 0..docs.page_count(), &VixV4ScanOptions::default())
        .unwrap();
    assert_eq!(groups.len(), 16);
    assert_eq!(groups.values().sum::<u64>(), n as u64);

    // 6. Verify file-level & page-level bound pruning (zero IO when pruned!).
    let impossible_bound = ColumnBound {
        column: "status".into(),
        min: Some((BoundValue::I64(600), true)),
        max: None,
    };
    assert!(docs.can_prune_file(None, &[impossible_bound.clone()], &[]));
    let before = src.fetches();
    let mut pruned_rows = 0usize;
    docs.scan_page_range(
        0..docs.page_count(),
        &["status"],
        None,
        None,
        &[impossible_bound],
        &[],
        &VixV4ScanOptions::default(),
        &mut |b| {
            pruned_rows += b.num_rows();
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(pruned_rows, 0);
    assert_eq!(src.fetches(), before, "pruned scan must issue 0 fetches");
}

#[test]
fn v4_zero_decode_passthrough_merge_with_schema_widening() {
    let (b1, s1) = sample_batch(9_000, 1_796_085_600_000_000, false);
    let (b2, s2) = sample_batch(7_000, 1_796_080_000_000_000, true);

    let mut w1 = VixV4Writer::new(&b1.schema(), VixV4WriteOptions::default(), false).unwrap();
    w1.push_batch(b1, s1.clone(), None).unwrap();
    let f1 = w1.finish().unwrap();

    let mut w2 = VixV4Writer::new(&b2.schema(), VixV4WriteOptions::default(), false).unwrap();
    w2.push_batch(b2, s2.clone(), None).unwrap();
    let f2 = w2.finish().unwrap();

    let d1 = VixDocsV4::open(Bytes::from(f1.output.to_bytes().unwrap())).unwrap();
    let d2 = VixDocsV4::open(Bytes::from(f2.output.to_bytes().unwrap())).unwrap();

    let merged = merge_v4_passthrough(&[d1, d2], None).unwrap();
    assert_eq!(merged.row_count, 16_000);
    assert_eq!(merged.stripe_count, 2);

    let dm = VixDocsV4::open(Bytes::from(merged.output.to_bytes().unwrap())).unwrap();
    // Verify `_source` across both merged stripes (each stripe has its own 64 KiB dict!).
    let check_ids = vec![0u64, 8999, 9000, 15999];
    let got_src = dm
        .read_source_rows(&check_ids, &VixV4ScanOptions::default())
        .unwrap();
    assert_eq!(got_src[0], s1[0]);
    assert_eq!(got_src[1], s1[8999]);
    assert_eq!(got_src[2], s2[0]);
    assert_eq!(got_src[3], s2[6999]);

    // Verify schema-widened `extra_dyn` is NULL for input 1 rows and exact for input 2 rows!
    let mut non_null_dyn = 0usize;
    let mut total_dyn = 0usize;
    dm.scan_page_range(
        0..dm.page_count(),
        &["extra_dyn"],
        None,
        None,
        &[],
        &[],
        &VixV4ScanOptions::default(),
        &mut |b| {
            let col = b.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
            total_dyn += col.len();
            non_null_dyn += col.len() - col.null_count();
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(total_dyn, 16_000);
    assert_eq!(non_null_dyn, 7_000 / 5);
}

#[test]
fn vix_docs_transparent_v4_dispatch_and_early_stop_plist_cursor() {
    let n = 10_000usize;
    let (batch, sources) = sample_batch(n, 1_796_085_600_000_000, false);
    let mut writer = VixV4Writer::new(&batch.schema(), VixV4WriteOptions::default(), false).unwrap();
    writer.push_batch(batch.clone(), sources.clone(), None).unwrap();
    let finished = writer.finish().unwrap();
    let bytes = Bytes::from(finished.output.to_bytes().unwrap());

    // 1. Open through unified `VixDocs` facade (both in-memory and ranged) -> detects v4 automatically!
    let docs = crate::docs::VixDocs::open(bytes.clone()).unwrap();
    assert!(docs.as_v4().is_some());
    assert_eq!(docs.row_count(), n as u64);

    let src = CountingRangeSource::new(bytes);
    let docs_r = crate::docs::VixDocs::open_ranged(Arc::clone(&src) as Arc<dyn VixRangeSource>).unwrap();
    assert!(docs_r.as_v4().is_some());
    assert_eq!(src.fetches(), 1, "VixDocs::open_ranged(v4) must be 1 RTT!");

    // 2. Verify `VixDocs::eq_string_count` uses v4 dict-domain fast path!
    let cnt = docs_r
        .eq_string_count("route_id", "route_03", None)
        .unwrap()
        .unwrap();
    let expected_cnt = (0..n).filter(|&i| i % 16 == 3).count() as u64;
    assert_eq!(cnt, expected_cnt);

    // 3. Verify `VixDocs::scan_docs_selection_opts` + `read_docs` dispatch cleanly to v4!
    let sel: Vec<u64> = vec![0, 123, 5000, 9999];
    let read_batches = docs_r
        .read_docs(Some(&[SOURCE_COL_NAME.to_string()]), Some(sel.clone()), None)
        .unwrap();
    let got: Vec<String> = read_batches
        .iter()
        .flat_map(|b| {
            let a = b.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
            (0..a.len()).map(move |i| a.value(i).to_string())
        })
        .collect();
    let exp: Vec<String> = sel.iter().map(|&id| sources[id as usize].clone()).collect();
    assert_eq!(got, exp);

    // 4. Verify `PlistCursor::take_first_n_in_range` early-stop over an actual `.vxi` posting list!
    let mut iw_opts = crate::writer::VixWriterOptions::default();
    iw_opts.index_enabled = true;
    iw_opts.postings_plist_min_docs = 64;
    let mut iw = crate::writer::VixWriter::new(&batch.schema(), iw_opts, false);
    let src_arr = StringArray::from(sources);
    iw.push_batch_with_source(&batch, &src_arr, None).unwrap();
    let (data_v3, idx_opt) = iw.finish().unwrap();
    let idx_bytes = Bytes::from(idx_opt.expect("sidecar index bytes"));
    let reader =
        crate::reader::VixReader::open_with_index(Bytes::from(data_v3), Some(idx_bytes)).unwrap();
    let cur = reader
        .single_term_plist_cursor(&crate::query::VixQuery::Exact {
            field: "route_id".into(),
            token: b"route_03".to_vec(),
        })
        .unwrap()
        .expect("route_03 posting list");
    // In ts_desc files: ascend=false -> newest first (ascending doc_id);
    // ascend=true -> oldest first (descending doc_id).
    let newest_50 = cur.take_first_n_in_range(2000, 9000, 50, false).unwrap();
    let expected_newest_50: Vec<u32> = (2000u32..9000)
        .filter(|&i| i % 16 == 3)
        .take(50)
        .collect();
    assert_eq!(newest_50, expected_newest_50);
    let oldest_20 = cur.take_first_n_in_range(2000, 9000, 20, true).unwrap();
    let expected_oldest_20: Vec<u32> = (2000u32..9000)
        .rev()
        .filter(|&i| i % 16 == 3)
        .take(20)
        .collect();
    assert_eq!(oldest_20, expected_oldest_20);
}

#[test]
fn v4_review_regressions_vix_reader_sidecar_filters_unicode_nan_u64_and_concat_merge() {
    // 1. Validate `page_rows > u16::MAX` rejected cleanly at construction.
    let tiny_schema = Arc::new(Schema::new(vec![Field::new(
        TIMESTAMP_COL_NAME,
        DataType::Int64,
        false,
    )]));
    let bad_opts = VixV4WriteOptions {
        page_rows: 70_000,
        ..Default::default()
    };
    assert!(VixV4Writer::new(&tiny_schema, bad_opts, false).is_err());

    // 2. Build a rich v4 dataset with:
    //    - NULLs in string cols (Constant, DictUtf8, Zstd1Utf8, Sparse)
    //    - Non-ASCII Unicode mixed-case strings ("Café ÜBER Straße")
    //    - Float64 with NaN mixed into [1.0, 10.0]
    //    - UInt64 > i64::MAX (testing exact cmp_i128_vs_f64 stat comparison)
    let n = 400usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("route_id", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
        Field::new("const_tag", DataType::Utf8, true),
        Field::new("sparse_note", DataType::Utf8, true),
        Field::new("latency", DataType::Float64, true),
        Field::new("big_id", DataType::UInt64, true),
    ]));
    let base_ts: i64 = 1_796_085_600_000_000;
    let ts: Vec<i64> = (0..n).map(|i| base_ts - (i as i64) * 1_000).collect();
    let routes: Vec<Option<String>> = (0..n)
        .map(|i| (i % 10 != 0).then(|| format!("route_{:02}", i % 8)))
        .collect();
    let bodies: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i % 11 == 0 {
                None
            } else if i % 25 == 3 {
                Some(format!("row_{i}_Café_ÜBER_Straße_token"))
            } else {
                Some(format!("normal_ascii_payload_{i:06x}_xyz"))
            }
        })
        .collect();
    let const_tag: Vec<Option<String>> = (0..n).map(|i| (i % 5 != 0).then(|| "SAME".into())).collect();
    let sparse_note: Vec<Option<String>> = (0..n)
        .map(|i| (i % 50 == 7).then(|| format!("rare_{i}")))
        .collect();
    let latency: Vec<Option<f64>> = (0..n)
        .map(|i| {
            if i % 20 == 2 {
                Some(f64::NAN)
            } else {
                Some(1.0 + (i % 10) as f64)
            }
        })
        .collect();
    let big_base: u64 = (i64::MAX as u64) + 1_000_000;
    let big_id: Vec<Option<u64>> = (0..n).map(|i| Some(big_base + i as u64)).collect();
    let sources: Vec<String> = (0..n)
        .map(|i| format!("{{\"_timestamp\":{},\"idx\":{i}}}", ts[i]))
        .collect();

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts.clone())),
            Arc::new(StringArray::from(routes.clone())),
            Arc::new(StringArray::from(bodies.clone())),
            Arc::new(StringArray::from(const_tag.clone())),
            Arc::new(StringArray::from(sparse_note.clone())),
            Arc::new(Float64Array::from(latency.clone())),
            Arc::new(UInt64Array::from(big_id.clone())),
        ],
    )
    .unwrap();

    let w_opts = VixV4WriteOptions {
        page_rows: 128, // 4 pages: 128, 128, 128, 16
        source_block_rows: 32,
        stripe_pages: 2,
        ..Default::default()
    };
    let mut w = VixV4Writer::new(&schema, w_opts.clone(), false).unwrap();
    w.push_batch(batch.clone(), sources.clone(), None).unwrap();
    let fin = w.finish().unwrap();
    let v4_bytes = Bytes::from(fin.output.to_bytes().unwrap());
    let v4 = VixDocsV4::open(v4_bytes.clone()).unwrap();

    // 3. Empty needle "" MUST NOT match NULL rows across DictUtf8, Zstd1Utf8, Constant, Sparse!
    for (col, expected_non_null) in [
        ("route_id", routes.iter().filter(|x| x.is_some()).count()),
        ("body", bodies.iter().filter(|x| x.is_some()).count()),
        ("const_tag", const_tag.iter().filter(|x| x.is_some()).count()),
        ("sparse_note", sparse_note.iter().filter(|x| x.is_some()).count()),
    ] {
        let hits = v4
            .eval_str_predicate_rows(
                &VixV4StrPredicate::substring(col, "", false),
                0..v4.page_count(),
                None,
                &VixV4ScanOptions::default(),
            )
            .unwrap();
        assert_eq!(
            hits.len(),
            expected_non_null,
            "empty needle must exclude NULLs on column {col}"
        );
    }

    // 4. Non-ASCII Unicode case-insensitive match ("café_über" matches "Café_ÜBER")!
    let unicode_hits = v4
        .eval_str_predicate_rows(
            &VixV4StrPredicate::substring("body", "café_über", true),
            0..v4.page_count(),
            None,
            &VixV4ScanOptions::default(),
        )
        .unwrap();
    let exp_unicode: Vec<u64> = (0..n as u64)
        .filter(|&i| i % 11 != 0 && i % 25 == 3)
        .collect();
    assert_eq!(unicode_hits, exp_unicode);

    // 5. Straddling timestamp_filter + LIMIT: must NOT count out-of-range rows toward limit!
    // Pick a window that starts halfway into page 0 (row 50..250 -> ts in [ts[250], ts[50])).
    let ts_lo = ts[250];
    let ts_hi = ts[50];
    let mut got_ts = Vec::new();
    v4.scan_page_range(
        0..v4.page_count(),
        &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
        None,
        Some((ts_lo, ts_hi)),
        &[],
        &[],
        &VixV4ScanOptions {
            limit: Some(10),
            ..Default::default()
        },
        &mut |b| {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..a.len() {
                got_ts.push(a.value(i));
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(got_ts.len(), 10);
    for &v in &got_ts {
        assert!(v >= ts_lo && v < ts_hi, "ts {v} outside [{ts_lo}, {ts_hi})");
    }
    assert_eq!(got_ts, ts[51..61].to_vec());

    // 6. Float NaN MUST NOT satisfy `latency >= 1.0` even though page min=1.0, max=10.0!
    let mut lat_rows = 0usize;
    v4.scan_page_range(
        0..v4.page_count(),
        &["latency"],
        None,
        None,
        &[ColumnBound {
            column: "latency".into(),
            min: Some((BoundValue::F64(1.0), true)),
            max: None,
        }],
        &[],
        &VixV4ScanOptions::default(),
        &mut |b| {
            let a = b.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..a.len() {
                assert!(!a.value(i).is_nan(), "NaN row must be rejected by latency >= 1.0");
            }
            lat_rows += b.num_rows();
            Ok(())
        },
    )
    .unwrap();
    let exp_non_nan = latency.iter().filter(|x| x.is_some_and(|v| !v.is_nan())).count();
    assert_eq!(lat_rows, exp_non_nan);

    // 7. Large UInt64 > i64::MAX exact stat comparison with BoundValue::F64 (no false pruning!).
    let big_bound = ColumnBound {
        column: "big_id".into(),
        min: Some((BoundValue::F64((big_base as f64) - 1e12), true)),
        max: None,
    };
    assert!(!v4.can_prune_file(None, &[big_bound], &[]));

    // 8. Unsorted / duplicate `row_selection` + OOB doc_id validation!
    let oob = v4.scan_page_range(
        0..v4.page_count(),
        &[TIMESTAMP_COL_NAME],
        Some(&[n as u64]),
        None,
        &[],
        &[],
        &VixV4ScanOptions::default(),
        &mut |_| Ok(()),
    );
    assert!(oob.is_err(), "OOB doc_id must error");
    let mut unsorted_got = Vec::new();
    v4.scan_page_range(
        0..v4.page_count(),
        &[TIMESTAMP_COL_NAME],
        Some(&[300, 10, 10, 150]),
        None,
        &[],
        &[],
        &VixV4ScanOptions::default(),
        &mut |b| {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..a.len() {
                unsorted_got.push(a.value(i));
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(unsorted_got, vec![ts[10], ts[150], ts[300]]);

    // 9. `VixDocs` v4 methods: eq_string_top_n, eq_string_histogram, scan_docs_row_range,
    //    and `scan_docs_ts_desc_merged` on a passthrough-merged ROW_ORDER_CONCAT v4 file!
    let mut w2 = VixV4Writer::new(&schema, w_opts, false).unwrap();
    // Build a second v4 file with interleaved timestamps (+500 us offset) to verify true k-way merge!
    let ts2: Vec<i64> = ts.iter().map(|&t| t + 500).collect();
    let batch2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts2.clone())),
            Arc::new(StringArray::from(routes.clone())),
            Arc::new(StringArray::from(bodies.clone())),
            Arc::new(StringArray::from(const_tag.clone())),
            Arc::new(StringArray::from(sparse_note.clone())),
            Arc::new(Float64Array::from(latency.clone())),
            Arc::new(UInt64Array::from(big_id.clone())),
        ],
    )
    .unwrap();
    w2.push_batch(batch2, sources.clone(), None).unwrap();
    let v4_b_bytes = Bytes::from(w2.finish().unwrap().output.to_bytes().unwrap());
    let merged = merge_v4_passthrough(
        &[
            VixDocsV4::open(v4_bytes.clone()).unwrap(),
            VixDocsV4::open(v4_b_bytes).unwrap(),
        ],
        None,
    )
    .unwrap();
    let merged_bytes = Bytes::from(merged.output.to_bytes().unwrap());
    let merged_docs = crate::docs::VixDocs::open(merged_bytes).unwrap();
    assert!(merged_docs.ts_desc_row_ranges().is_some());
    assert_eq!(
        merged_docs.ts_desc_row_ranges().unwrap(),
        vec![0..n as u64, n as u64..(2 * n) as u64]
    );

    // K-way ts_desc merge over concat v4 file with LIMIT 20 -> must be strictly DESC!
    let mut merged_ts = Vec::new();
    merged_docs
        .scan_docs_ts_desc_merged(
            Some(&[TIMESTAMP_COL_NAME.to_string(), "route_id".to_string()]),
            None,
            None,
            &[],
            Some(20),
            &mut || Ok(()),
            &mut |b| {
                let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..a.len() {
                    merged_ts.push(a.value(i));
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(merged_ts.len(), 20);
    assert!(merged_ts.windows(2).all(|w| w[0] >= w[1]));
    assert_eq!(merged_ts[0], ts2[0]);
    assert_eq!(merged_ts[1], ts[0]);

    // eq_string_top_n (desc & asc) + eq_string_histogram + scan_docs_row_range
    let docs1 = crate::docs::VixDocs::open(v4_bytes.clone()).unwrap();
    let top5_desc = docs1
        .eq_string_top_n("route_id", "route_03", None, 5, false)
        .unwrap()
        .unwrap();
    assert_eq!(top5_desc.len(), 5);
    assert!(top5_desc.windows(2).all(|w| w[0].0 >= w[1].0));
    let top5_asc = docs1
        .eq_string_top_n("route_id", "route_03", None, 5, true)
        .unwrap()
        .unwrap();
    assert_eq!(top5_asc.len(), 5);
    assert!(top5_asc.windows(2).all(|w| w[0].0 <= w[1].0));

    let hist = docs1
        .eq_string_histogram("route_id", "route_03", None, ts[n - 1], 100_000, 5, 0)
        .unwrap()
        .unwrap();
    let exp_route3 = routes.iter().filter(|r| r.as_deref() == Some("route_03")).count() as u64;
    assert_eq!(hist.iter().sum::<u64>(), exp_route3);

    let mut range_ts = Vec::new();
    docs1
        .scan_docs_row_range(Some(&[TIMESTAMP_COL_NAME.to_string()]), 50..310, &mut |b| {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..a.len() {
                range_ts.push(a.value(i));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(range_ts, ts[50..310].to_vec());

    // 10. `VixReader` opening a v4 data file paired with a `.vxi` sidecar index!
    let mut iw_opts = crate::writer::VixWriterOptions::default();
    iw_opts.index_enabled = true;
    let mut iw = crate::writer::VixWriter::new(&schema, iw_opts, false);
    let src_arr = StringArray::from(sources.clone());
    iw.push_batch_with_source(&batch, &src_arr, None).unwrap();
    let (_v3_data, sidecar_opt) = iw.finish().unwrap();
    let sidecar_bytes = Bytes::from(sidecar_opt.expect("sidecar .vxi"));

    // Both in-memory and ranged open_ranged_with_index must succeed on v4 data + .vxi!
    let vr_mem =
        crate::reader::VixReader::open_with_index(v4_bytes.clone(), Some(sidecar_bytes.clone()))
            .unwrap();
    let data_src = CountingRangeSource::new(v4_bytes);
    let idx_src = CountingRangeSource::new(sidecar_bytes);
    let vr_ranged = crate::reader::VixReader::open_ranged_with_index(
        Arc::clone(&data_src) as Arc<dyn VixRangeSource>,
        Some(Arc::clone(&idx_src) as Arc<dyn VixRangeSource>),
    )
    .unwrap();
    // Index eval works without touching v4 cols/source blobs!
    let bm = vr_ranged
        .eval(&crate::query::VixQuery::Exact {
            field: "route_id".into(),
            token: b"route_03".to_vec(),
        })
        .unwrap();
    assert_eq!(bm.count_set_bits() as u64, exp_route3);

    // Docs reads through VixReader + DocsPointReader match exact data!
    let col_all = vr_ranged.read_docs_column("route_id").unwrap();
    assert_eq!(col_all.len(), n);
    let pt_batch = vr_ranged
        .read_docs_columns_rows(&[TIMESTAMP_COL_NAME, "route_id", SOURCE_COL_NAME], &[3, 127, 255])
        .unwrap();
    assert_eq!(pt_batch.num_rows(), 3);
    assert_eq!(
        pt_batch
            .column(2)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(1),
        sources[127]
    );
    let detached_batch = vr_mem
        .detached_docs()
        .read_columns_rows(&[TIMESTAMP_COL_NAME, "route_id"], &[0, 399])
        .unwrap();
    assert_eq!(detached_batch.num_rows(), 2);
    let dict_chunks = vr_ranged.read_docs_column_dict("route_id").unwrap();
    assert_eq!(
        dict_chunks.iter().map(|c| c.codes.len()).sum::<usize>(),
        n
    );
}

#[test]
fn v4_item10_bound_late_source_io_savings_no_double_fetch_and_zero_alloc_row_range() {
    // 32,768 rows across 4 pages (8,192 rows/page) and 512 source micro-blocks (64 rows/block).
    // Only 16 rows (0.05%, 4 per page) satisfy `status >= 500 AND latency > 2000.0`.
    let n = 32_768usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("status", DataType::Int64, true),
        Field::new("latency", DataType::Float64, true),
        Field::new("route_id", DataType::Utf8, true),
    ]));
    let base_ts: i64 = 1_796_085_600_000_000;
    let ts: Vec<i64> = (0..n).map(|i| base_ts - (i as i64) * 100).collect();
    let status: Vec<i64> = (0..n)
        .map(|i| if i % 2048 == 77 { 503 } else { 200 })
        .collect();
    let latency: Vec<f64> = (0..n)
        .map(|i| if i % 2048 == 77 { 3500.5 } else { 12.5 })
        .collect();
    let routes: Vec<String> = (0..n)
        .map(|i| format!("route_{:02}", i % 16))
        .collect();
    let pad = "x".repeat(400);
    let sources: Vec<String> = (0..n)
        .map(|i| {
            format!(
                "{{\"_timestamp\":{},\"status\":{},\"seq\":{},\"pad\":\"{pad}_{i:08x}\"}}",
                ts[i], status[i], i
            )
        })
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts.clone())),
            Arc::new(Int64Array::from(status.clone())),
            Arc::new(Float64Array::from(latency.clone())),
            Arc::new(StringArray::from(routes.clone())),
        ],
    )
    .unwrap();

    let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
    w.push_batch(batch, sources.clone(), None).unwrap();
    let fin = w.finish().unwrap();
    let total_source_bytes = fin.source_bytes as usize;
    let bytes = Bytes::from(fin.output.to_bytes().unwrap());

    // 1. Verify bound-first late `_source` materialization fetches ONLY ~16 touched micro-blocks
    //    (far smaller than `total_source_bytes`) and NEVER double-fetches projected filter cols!
    let src = CountingRangeSource::new(bytes.clone());
    let v4 = VixDocsV4::open_ranged(Arc::clone(&src) as Arc<dyn VixRangeSource>).unwrap();
    let bytes_after_open = src.bytes();
    let bounds = vec![
        ColumnBound {
            column: "status".into(),
            min: Some((BoundValue::I64(500), true)),
            max: None,
        },
        ColumnBound {
            column: "latency".into(),
            min: Some((BoundValue::F64(2000.0), false)),
            max: None,
        },
    ];
    let mut matched_sources = Vec::new();
    let mut matched_status = Vec::new();
    v4.scan_page_range(
        0..v4.page_count(),
        &[TIMESTAMP_COL_NAME, "status", "latency", SOURCE_COL_NAME],
        None,
        None,
        &bounds,
        &[],
        &VixV4ScanOptions::default(),
        &mut |b| {
            let st = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            let s = b.column(3).as_any().downcast_ref::<StringViewArray>().unwrap();
            for i in 0..b.num_rows() {
                matched_status.push(st.value(i));
                matched_sources.push(s.value(i).to_string());
            }
            Ok(())
        },
    )
    .unwrap();
    let scan_io_bytes = src.bytes() - bytes_after_open;
    let expected_ids: Vec<usize> = (0..n).filter(|&i| i % 2048 == 77).collect();
    assert_eq!(matched_status.len(), expected_ids.len());
    assert!(matched_status.iter().all(|&v| v == 503));
    let expected_sources: Vec<String> = expected_ids.iter().map(|&i| sources[i].clone()).collect();
    assert_eq!(matched_sources, expected_sources);
    assert!(
        scan_io_bytes < total_source_bytes / 4,
        "late _source materialization must skip untouched micro-blocks (read {scan_io_bytes} B vs full source {total_source_bytes} B)"
    );

    // 2. Verify zero-alloc `scan_row_range_filtered` across:
    //    (a) single-page partial slice (100..250) with `_source`
    //    (b) multi-page spanning partial start + full interior pages + partial end (5000..26000)
    //    (c) same range WITH `column_bounds` + `timestamp_filter`!
    let v4_mem = VixDocsV4::open(bytes).unwrap();
    for (r_start, r_end) in [(100u64, 250u64), (5_000, 26_000), (8_192, 16_384)] {
        let mut got_ts = Vec::new();
        let mut got_src = Vec::new();
        v4_mem
            .scan_row_range(
                &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
                r_start..r_end,
                &VixV4ScanOptions::default(),
                &mut |b| {
                    let t = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    let s = b.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                    for i in 0..b.num_rows() {
                        got_ts.push(t.value(i));
                        got_src.push(s.value(i).to_string());
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(got_ts, ts[r_start as usize..r_end as usize]);
        assert_eq!(got_src, sources[r_start as usize..r_end as usize]);
    }

    let mut filt_ts = Vec::new();
    v4_mem
        .scan_row_range_filtered(
            &[TIMESTAMP_COL_NAME, "status", SOURCE_COL_NAME],
            5_000..26_000,
            Some((ts[24_000], ts[6_000])),
            &bounds,
            &VixV4ScanOptions::default(),
            &mut |b| {
                let t = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..b.num_rows() {
                    filt_ts.push(t.value(i));
                }
                Ok(())
            },
        )
        .unwrap();
    let exp_filt_ts: Vec<i64> = (6_001..=24_000)
        .filter(|&i| i % 2048 == 77)
        .map(|i| ts[i])
        .collect();
    assert_eq!(filt_ts, exp_filt_ts);
}

/// Verify `.232` live-dev fixes:
/// 1. `VixReader::visit_docs_dict_chunks` on v4 emits compact dictionaries:
///    - `Constant` page -> `values.len() == 1` (never 8,192 fake codes!)
///    - `DictUtf8` page -> native `values.len() <= distinct`
///    - `AllNull` page -> `values.len() == 0`
/// 2. Wave-level `str_predicates` on `scan_page_range` + `scan_docs_ts_desc_merged_selection_owned_with_str_preds`
///    skips `_source` IO on 0-hit pages.
#[test]
fn v4_compact_dict_chunks_and_wave_level_str_predicates_on_concat() {
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("const_ns", DataType::Utf8, true),
        Field::new("dict_svc", DataType::Utf8, true),
        Field::new("null_col", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
    ]));
    let n = 32_768usize; // 4 full 8,192-row pages
    let ts: Vec<i64> = (0..n).map(|i| 500_000_000 - (i as i64) * 100).collect();
    let const_ns: Vec<&str> = vec!["kube-system"; n];
    let dict_svc: Vec<String> = (0..n).map(|i| format!("svc-{}", i % 7)).collect();
    let null_col: Vec<Option<&str>> = vec![None; n];
    let body: Vec<String> = (0..n)
        .map(|i| {
            if i == 10 || i == 20 {
                format!("row-{i} GET /api/v1/hit 10.20.99.1 HTTP/1.1")
            } else {
                format!("row-{i} ordinary background message payload #{i:08x}")
            }
        })
        .collect();
    let sources: Vec<String> = (0..n)
        .map(|i| {
            format!(
                r#"{{"_timestamp":{},"body":"{}","pad":"{}"}}"#,
                ts[i],
                body[i],
                "x".repeat(256)
            )
        })
        .collect();

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts.clone())),
            Arc::new(StringArray::from(const_ns)),
            Arc::new(StringArray::from(dict_svc)),
            Arc::new(StringArray::from(null_col)),
            Arc::new(StringArray::from(body)),
        ],
    )
    .unwrap();
    let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
    w.push_batch(batch, sources, None).unwrap();
    let fin = w.finish().unwrap();
    let bytes = Bytes::from(fin.output.to_bytes().unwrap());

    let rdr = crate::VixReader::open_ranged_with_index(
        crate::BytesRangeSource::new("dict_test.vix", bytes.clone()),
        None,
    )
    .unwrap();

    // Constant column: 32,768 rows across 4 pages -> every chunk MUST have values.len() == 1!
    let mut const_total = 0u64;
    rdr.visit_docs_dict_chunks("const_ns", 1_000..30_000, true, &mut |chunk| {
        assert_eq!(
            chunk.values.len(),
            1,
            "Constant page must emit 1 dict entry, not 8192"
        );
        assert_eq!(chunk.timestamps.as_ref().unwrap().len(), chunk.codes.len());
        const_total += chunk.codes.len() as u64;
        Ok(())
    })
    .unwrap();
    assert_eq!(const_total, 29_000);

    // DictUtf8 column: 7 distinct values -> every chunk MUST have values.len() <= 7!
    let mut svc_counts: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    rdr.visit_docs_dict_chunks("dict_svc", 0..n as u64, false, &mut |chunk| {
        assert!(
            chunk.values.len() <= 7,
            "DictUtf8 page must preserve native dict (got {})",
            chunk.values.len()
        );
        let sa = chunk.values.as_any().downcast_ref::<StringViewArray>().unwrap();
        for i in 0..chunk.codes.len() {
            let c = chunk.codes.value(i) as usize;
            *svc_counts.entry(sa.value(c).to_string()).or_insert(0) += 1;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(svc_counts.len(), 7);
    assert_eq!(svc_counts.values().sum::<u64>(), n as u64);

    // AllNull column: every chunk MUST have values.len() == 0 and all-null codes!
    let mut null_rows = 0usize;
    rdr.visit_docs_dict_chunks("null_col", 0..n as u64, false, &mut |chunk| {
        assert_eq!(chunk.values.len(), 0);
        assert_eq!(chunk.codes.null_count(), chunk.codes.len());
        null_rows += chunk.codes.len();
        Ok(())
    })
    .unwrap();
    assert_eq!(null_rows, n);

    // Wave-level SIMD str_predicate + late _source: only 2 hits in page 0 -> pages 1..3 skip _source IO!
    let counting = CountingRangeSource::new(bytes.clone());
    let v4 = VixDocsV4::open_ranged(Arc::clone(&counting) as Arc<dyn VixRangeSource>).unwrap();
    let before_bytes = counting.bytes();
    let mut got_ts = Vec::new();
    v4.scan_page_range(
        0..v4.page_count(),
        &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
        None,
        None,
        &[],
        &[VixV4StrPredicate::substring("body", "10.20.99.1", false)],
        &VixV4ScanOptions::default(),
        &mut |b| {
            let t = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..b.num_rows() {
                got_ts.push(t.value(i));
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(got_ts, vec![ts[10], ts[20]]);
    let fetched_bytes = counting.bytes() - before_bytes;
    assert!(
        fetched_bytes < bytes.len() / 2,
        "str_predicates must skip _source on 0-hit pages: fetched {fetched_bytes} vs file {}",
        bytes.len()
    );

    // Concat 2-file passthrough merge -> scan_docs_ts_desc_merged_selection_owned_with_str_preds
    let v4_a = VixDocsV4::open(bytes.clone()).unwrap();
    let v4_b = VixDocsV4::open(bytes).unwrap();
    let merged = crate::v4::writer::merge_v4_passthrough(&[v4_a, v4_b], None).unwrap();
    let merged_bytes = Bytes::from(merged.output.to_bytes().unwrap());
    let docs = crate::VixDocs::open(merged_bytes).unwrap();
    let mut merged_hits = Vec::new();
    docs.scan_docs_ts_desc_merged_selection_owned_with_str_preds(
        Some(&[TIMESTAMP_COL_NAME.to_string(), SOURCE_COL_NAME.to_string()]),
        None,
        None,
        &[],
        &[VixV4StrPredicate::substring("body", "10.20.99.1", false)],
        None,
        &mut || Ok(Arc::new(())),
        &mut |b| {
            let t = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..b.num_rows() {
                merged_hits.push(t.value(i));
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(merged_hits, vec![ts[10], ts[10], ts[20], ts[20]]);
}

#[test]
fn v4_meta_v2_wide_schema_compact_size_and_1rtt_select_star() {
    // Wide 1,000-column schema (10 dense hot columns + 990 sparse/mostly-null columns),
    // 32,768 rows across 4 pages and 2 stripes (16,384 rows/stripe).
    let n = 32_768usize;
    let n_sparse_cols = 990usize;
    let base_ts: i64 = 1_796_200_000_000_000;

    let mut fields = vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("status", DataType::Int64, true),
        Field::new("latency", DataType::Float64, true),
        Field::new("service", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
    ];
    for k in 0..5 {
        fields.push(Field::new(format!("hot_i64_{k}"), DataType::Int64, true));
    }
    for k in 0..n_sparse_cols {
        fields.push(Field::new(format!("sparse_col_{k:04}"), DataType::Utf8, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let ts: Vec<i64> = (0..n).map(|i| base_ts - (i as i64) * 50).collect();
    let status: Vec<i64> = (0..n).map(|i| [200, 200, 200, 404, 500][i % 5]).collect();
    let latency: Vec<f64> = (0..n).map(|i| (i % 500) as f64 * 1.25).collect();
    let service: Vec<String> = (0..n).map(|i| format!("svc-{:02}", i % 12)).collect();
    let body: Vec<String> = (0..n)
        .map(|i| format!("req_{i:06} path=/api/v1/items/{}", i % 100))
        .collect();
    let sources: Vec<String> = (0..n)
        .map(|i| {
            format!(
                "{{\"_timestamp\":{},\"status\":{},\"service\":\"{}\",\"body\":\"{}\"}}",
                ts[i], status[i], service[i], body[i]
            )
        })
        .collect();

    let mut cols: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(Int64Array::from(ts.clone())),
        Arc::new(Int64Array::from(status.clone())),
        Arc::new(Float64Array::from(latency.clone())),
        Arc::new(StringArray::from(service.clone())),
        Arc::new(StringArray::from(body.clone())),
    ];
    for k in 0..5 {
        let v: Vec<i64> = (0..n).map(|i| (i as i64) + (k as i64) * 7).collect();
        cols.push(Arc::new(Int64Array::from(v)));
    }
    // 989 all-null or ultra-sparse columns (populated only on 1 page) + 1 known sparse col.
    let all_null_utf8 = arrow::array::new_null_array(&DataType::Utf8, n);
    for k in 0..n_sparse_cols {
        if k == 0 {
            let sp: Vec<Option<String>> = (0..n)
                .map(|i| (i % 4096 == 17).then(|| format!("rare_val_{i}")))
                .collect();
            cols.push(Arc::new(StringArray::from(sp)));
        } else if k < 40 {
            // Non-null only in page 2 (rows 16384..24576).
            let sp: Vec<Option<String>> = (0..n)
                .map(|i| (i == 16_384 + k).then(|| format!("p2_{k}")))
                .collect();
            cols.push(Arc::new(StringArray::from(sp)));
        } else {
            cols.push(Arc::clone(&all_null_utf8));
        }
    }
    let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();

    let write_ver = |meta_ver: u16| {
        let opts = VixV4WriteOptions {
            stripe_pages: 2,
            meta_version: meta_ver,
            ..Default::default()
        };
        let mut w = VixV4Writer::new(&schema, opts, false).unwrap();
        w.push_batch(batch.clone(), sources.clone(), None).unwrap();
        w.finish().unwrap()
    };
    let fin_v1 = write_ver(META_VERSION_V1);
    let fin_v2 = write_ver(META_VERSION_V2);
    let bytes_v1 = Bytes::from(fin_v1.output.to_bytes().unwrap());
    let bytes_v2 = Bytes::from(fin_v2.output.to_bytes().unwrap());

    assert!(
        fin_v2.meta_bytes * 4 < fin_v1.meta_bytes,
        "v2 meta_v4 ({} B) must be >4x smaller than v1 ({} B) on 1,000-col wide schema",
        fin_v2.meta_bytes,
        fin_v1.meta_bytes
    );

    // Open v2 ranged with default 768 KiB tail -> 1 RTT open, then SELECT * LIMIT 50 -> 1 extra RTT!
    let src_v2 = CountingRangeSource::new(bytes_v2.clone());
    let rdr_v2 = VixDocsV4::open_ranged(Arc::clone(&src_v2) as Arc<dyn VixRangeSource>).unwrap();
    assert_eq!(rdr_v2.meta().meta_version, META_VERSION_V2);
    assert_eq!(rdr_v2.meta().stripes.len(), 2);
    assert_eq!(src_v2.fetches(), 1, "v2 wide open_ranged must be 1 RTT");

    let src_v1 = CountingRangeSource::new(bytes_v1.clone());
    let rdr_v1 = VixDocsV4::open_ranged(Arc::clone(&src_v1) as Arc<dyn VixRangeSource>).unwrap();
    assert_eq!(rdr_v1.meta().meta_version, META_VERSION_V1);
    assert!(
        rdr_v2.shared().retained_bytes() < rdr_v1.shared().retained_bytes(),
        "v2 retained_bytes ({}) should be smaller than v1 ({})",
        rdr_v2.shared().retained_bytes(),
        rdr_v1.shared().retained_bytes()
    );

    // Cold SELECT * ORDER BY _timestamp DESC LIMIT 50 (Page 0 / Stripe 0):
    // `_timestamp` page table is inlined in meta_v4 AND Stripe 0 `source_dir_v4` sits
    // immediately before meta_v4 inside the 768 KiB tail!
    let fetches_before_select_star = src_v2.fetches();
    let bytes_before_select_star = src_v2.bytes();
    let mut got_star_ts = Vec::new();
    let mut got_star_src = Vec::new();
    rdr_v2
        .scan_page_range(
            0..rdr_v2.page_count(),
            &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
            None,
            None,
            &[],
            &[],
            &VixV4ScanOptions {
                limit: Some(50),
                ..Default::default()
            },
            &mut |b| {
                let t = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let s = b
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                for i in 0..b.num_rows() {
                    got_star_ts.push(t.value(i));
                    got_star_src.push(s.value(i).to_string());
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(got_star_ts, ts[..50]);
    assert_eq!(got_star_src, sources[..50]);
    let select_star_rtts = src_v2.fetches() - fetches_before_select_star;
    let select_star_data_bytes = src_v2.bytes() - bytes_before_select_star;
    // 1 fetch for `_timestamp` page 0 + 1 fetch for Stripe 0 `_source` micro-block(s)
    // (0 extra RTTs for `_timestamp` page_table or Stripe 0 `source_dir_v4`!).
    assert!(
        select_star_rtts <= 2,
        "v2 SELECT * LIMIT 50 must not incur extra RTTs for _timestamp pt or Stripe 0 source_dir (got {select_star_rtts} fetches)"
    );
    assert!(
        select_star_data_bytes < 64 * 1024,
        "v2 SELECT * LIMIT 50 must clip to Page 0's first micro-block (<64 KiB, got {select_star_data_bytes} B)"
    );

    // Read Stripe 1 (pages 2..4) -> lazy Stripe 1 `source_dir_v4` load -> exact match!
    let mut s1_sources = Vec::new();
    rdr_v2
        .scan_page_range(
            2..4,
            &[SOURCE_COL_NAME],
            None,
            None,
            &[],
            &[],
            &VixV4ScanOptions::default(),
            &mut |b| {
                let s = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                for i in 0..b.num_rows() {
                    s1_sources.push(s.value(i).to_string());
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(s1_sources, sources[16_384..]);

    // Verify v1 lazy decode and v2 selective 3-column page-table load match byte-for-byte!
    let read_3 = |rdr: &VixDocsV4| {
        let mut out: Vec<(String, Option<String>, Option<String>)> = Vec::with_capacity(n);
        rdr.scan_page_range(
            0..rdr.page_count(),
            &["service", "sparse_col_0000", "sparse_col_0500"],
            None,
            None,
            &[],
            &[],
            &VixV4ScanOptions::default(),
            &mut |b| {
                let c0 = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                let c1 = b
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                let c2 = b
                    .column(2)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                for i in 0..b.num_rows() {
                    out.push((
                        c0.value(i).to_string(),
                        c1.is_valid(i).then(|| c1.value(i).to_string()),
                        c2.is_valid(i).then(|| c2.value(i).to_string()),
                    ));
                }
                Ok(())
            },
        )
        .unwrap();
        out
    };
    let v1_rows = read_3(&rdr_v1);
    let v2_rows = read_3(&rdr_v2);
    assert_eq!(v1_rows, v2_rows);
    assert_eq!(
        v2_rows.iter().filter(|r| r.1.is_some()).count(),
        (0..n).filter(|i| i % 4096 == 17).count()
    );
    assert!(v2_rows.iter().all(|r| r.2.is_none()));
}

#[test]
fn v4_mixed_v1_v2_passthrough_merge_and_adaptive_micro_blocks() {
    // Input A: v1, 12,000 narrow VPC-flow-like rows (~160 B each) -> adaptive micro-blocks scale up to 256 rows/block!
    let n_a = 12_000usize;
    let schema_a = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("bytes", DataType::Int64, true),
        Field::new("action", DataType::Utf8, true),
    ]));
    let ts_a: Vec<i64> = (0..n_a)
        .map(|i| 1_796_100_000_000_000 - (i as i64) * 100)
        .collect();
    let bytes_a: Vec<i64> = (0..n_a).map(|i| 64 + (i % 1024) as i64).collect();
    let act_a: Vec<String> = (0..n_a)
        .map(|i| if i % 10 == 0 { "REJECT" } else { "ACCEPT" }.to_string())
        .collect();
    let src_a: Vec<String> = (0..n_a)
        .map(|i| {
            format!(
                "{{\"_timestamp\":{},\"src\":\"10.0.{}.{}\",\"bytes\":{},\"action\":\"{}\"}}",
                ts_a[i],
                (i / 256) % 256,
                i % 256,
                bytes_a[i],
                act_a[i]
            )
        })
        .collect();
    let batch_a = RecordBatch::try_new(
        Arc::clone(&schema_a),
        vec![
            Arc::new(Int64Array::from(ts_a.clone())),
            Arc::new(Int64Array::from(bytes_a.clone())),
            Arc::new(StringArray::from(act_a.clone())),
        ],
    )
    .unwrap();
    let mut wa = VixV4Writer::new(
        &schema_a,
        VixV4WriteOptions {
            meta_version: META_VERSION_V1,
            adaptive_source_block_rows: true,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    wa.push_batch(batch_a, src_a.clone(), None).unwrap();
    let bytes_file_a = Bytes::from(wa.finish().unwrap().output.to_bytes().unwrap());
    let rdr_a = VixDocsV4::open(bytes_file_a.clone()).unwrap();
    assert_eq!(rdr_a.meta().meta_version, META_VERSION_V1);
    // Adaptive micro-blocks on ~80B rows must scale up to 256 rows/block (<= 48 blocks vs 188 at fixed 64!).
    assert!(
        rdr_a.meta().source_blocks.len() <= 50,
        "narrow rows should adaptively widen source_block_rows to 256 (got {} blocks)",
        rdr_a.meta().source_blocks.len()
    );

    // Input B: v2, 10,000 wide JSON rows (~2 KB each) + widened column `extra_v2` -> stays at 64 rows/block!
    let n_b = 10_000usize;
    let schema_b = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("bytes", DataType::Int64, true),
        Field::new("action", DataType::Utf8, true),
        Field::new("extra_v2", DataType::Utf8, true),
    ]));
    let ts_b: Vec<i64> = (0..n_b)
        .map(|i| 1_796_050_000_000_000 - (i as i64) * 100)
        .collect();
    let bytes_b: Vec<i64> = (0..n_b).map(|i| 2048 + (i % 512) as i64).collect();
    let act_b: Vec<String> = (0..n_b)
        .map(|i| if i % 7 == 0 { "REJECT" } else { "ACCEPT" }.to_string())
        .collect();
    let extra_b: Vec<Option<String>> = (0..n_b)
        .map(|i| (i % 4 == 0).then(|| format!("v2_ext_{i}")))
        .collect();
    let pad = "p".repeat(1800);
    let src_b: Vec<String> = (0..n_b)
        .map(|i| {
            format!(
                "{{\"_timestamp\":{},\"bytes\":{},\"action\":\"{}\",\"pad\":\"{pad}_{i}\"}}",
                ts_b[i], bytes_b[i], act_b[i]
            )
        })
        .collect();
    let batch_b = RecordBatch::try_new(
        Arc::clone(&schema_b),
        vec![
            Arc::new(Int64Array::from(ts_b.clone())),
            Arc::new(Int64Array::from(bytes_b.clone())),
            Arc::new(StringArray::from(act_b.clone())),
            Arc::new(StringArray::from(extra_b.clone())),
        ],
    )
    .unwrap();
    let mut wb = VixV4Writer::new(
        &schema_b,
        VixV4WriteOptions {
            meta_version: META_VERSION_V2,
            adaptive_source_block_rows: true,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    wb.push_batch(batch_b, src_b.clone(), None).unwrap();
    let bytes_file_b = Bytes::from(wb.finish().unwrap().output.to_bytes().unwrap());
    let rdr_b = VixDocsV4::open(bytes_file_b.clone()).unwrap();
    assert_eq!(rdr_b.meta().meta_version, META_VERSION_V2);
    assert!(
        rdr_b.meta().stripes[0].source_block_count >= 150,
        "wide 2KB rows should stay at 64 rows/block (got {})",
        rdr_b.meta().stripes[0].source_block_count
    );

    // Merge [A(v1, 256-row blocks), B(v2, 64-row blocks)] -> emit v2, AND [B, A] -> emit v1!
    let merged_v2_fin =
        merge_v4_passthrough_with_meta_version(&[rdr_a, rdr_b], None, META_VERSION_V2).unwrap();
    let merged_v2_bytes = Bytes::from(merged_v2_fin.output.to_bytes().unwrap());
    let rdr_mv2 = VixDocsV4::open_ranged(
        CountingRangeSource::new(merged_v2_bytes.clone()) as Arc<dyn VixRangeSource>
    )
    .unwrap();
    assert_eq!(rdr_mv2.meta().meta_version, META_VERSION_V2);
    assert_eq!(rdr_mv2.row_count(), (n_a + n_b) as u64);

    let rdr_b2 = VixDocsV4::open(bytes_file_b).unwrap();
    let rdr_a2 = VixDocsV4::open(bytes_file_a).unwrap();
    let merged_v1_fin =
        merge_v4_passthrough_with_meta_version(&[rdr_b2, rdr_a2], None, META_VERSION_V1).unwrap();
    let merged_v1_bytes = Bytes::from(merged_v1_fin.output.to_bytes().unwrap());
    let rdr_mv1 = VixDocsV4::open_ranged(
        CountingRangeSource::new(merged_v1_bytes) as Arc<dyn VixRangeSource>
    )
    .unwrap();
    assert_eq!(rdr_mv1.meta().meta_version, META_VERSION_V1);
    assert_eq!(rdr_mv1.row_count(), (n_a + n_b) as u64);

    // Verify EVERY SINGLE ROW of `merged_v2` (`[A, B]`): full scan + straddling point reads!
    let mut expected_ts = ts_a.clone();
    expected_ts.extend_from_slice(&ts_b);
    let mut expected_src = src_a.clone();
    expected_src.extend_from_slice(&src_b);
    let mut expected_ext: Vec<Option<String>> = vec![None; n_a];
    expected_ext.extend_from_slice(&extra_b);

    let mut got_ts = Vec::with_capacity(n_a + n_b);
    let mut got_src = Vec::with_capacity(n_a + n_b);
    let mut got_ext = Vec::with_capacity(n_a + n_b);
    rdr_mv2
        .scan_page_range(
            0..rdr_mv2.page_count(),
            &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME, "extra_v2"],
            None,
            None,
            &[],
            &[],
            &VixV4ScanOptions::default(),
            &mut |b| {
                let t = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let s = b
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                let e = b
                    .column(2)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                for i in 0..b.num_rows() {
                    got_ts.push(t.value(i));
                    got_src.push(s.value(i).to_string());
                    got_ext.push(e.is_valid(i).then(|| e.value(i).to_string()));
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(got_ts, expected_ts);
    assert_eq!(got_src, expected_src);
    assert_eq!(got_ext, expected_ext);

    // Point reads straddling the v1(256-row) / v2(64-row) boundary!
    let pt_ids = [0u64, 255, 256, 11_999, 12_000, 12_063, 12_064, 21_999];
    let pt_ts_arr = rdr_mv2.read_column_rows(TIMESTAMP_COL_NAME, &pt_ids).unwrap();
    let pt_ts = pt_ts_arr.as_any().downcast_ref::<Int64Array>().unwrap();
    let pt_s = rdr_mv2
        .read_source_rows(&pt_ids, &VixV4ScanOptions::default())
        .unwrap();
    for (i, &id) in pt_ids.iter().enumerate() {
        assert_eq!(pt_ts.value(i), expected_ts[id as usize]);
        assert_eq!(pt_s[i], expected_src[id as usize]);
    }

    // Also verify `[B, A]` merged into v1 matches exact order!
    let pt_v1_s = rdr_mv1
        .read_source_rows(&[0, 9_999, 10_000, 21_999], &VixV4ScanOptions::default())
        .unwrap();
    assert_eq!(pt_v1_s[0], src_b[0]);
    assert_eq!(pt_v1_s[1], src_b[9_999]);
    assert_eq!(pt_v1_s[2], src_a[0]);
    assert_eq!(pt_v1_s[3], src_a[n_a - 1]);
}

#[test]
fn v4_shared_cache_rebind_concurrent_multi_file_and_edge_bounds() {
    // Edge values covering i64::MIN/MAX, u64::MIN/MAX, f64 NaN/-0.0/+inf/-inf, nulls, and DictUtf8.
    let n = 16_384usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("i_edge", DataType::Int64, true),
        Field::new("u_edge", DataType::UInt64, true),
        Field::new("f_edge", DataType::Float64, true),
        Field::new("svc", DataType::Utf8, true),
    ]));
    let ts: Vec<i64> = (0..n)
        .map(|i| 1_796_300_000_000_000 - (i as i64) * 10)
        .collect();
    let i_vals: Vec<Option<i64>> = (0..n)
        .map(|i| match i % 8 {
            0 => Some(i64::MIN),
            1 => Some(i64::MAX),
            2 => Some(0),
            3 => None,
            _ => Some((i as i64) - 5000),
        })
        .collect();
    let u_vals: Vec<Option<u64>> = (0..n)
        .map(|i| match i % 6 {
            0 => Some(0),
            1 => Some(u64::MAX),
            2 => None,
            _ => Some((i as u64) * 3),
        })
        .collect();
    let f_vals: Vec<Option<f64>> = (0..n)
        .map(|i| match i % 7 {
            0 => Some(f64::NAN),
            1 => Some(f64::INFINITY),
            2 => Some(f64::NEG_INFINITY),
            3 => Some(-0.0),
            4 => None,
            _ => Some((i % 200) as f64 - 50.0),
        })
        .collect();
    let svc_vals: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i % 11 == 0 {
                None
            } else {
                Some(format!("service-long-name-{:02}", i % 6))
            }
        })
        .collect();
    let sources: Vec<String> = (0..n).map(|i| format!("{{\"seq\":{i}}}")).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts.clone())),
            Arc::new(Int64Array::from(i_vals.clone())),
            Arc::new(UInt64Array::from(u_vals.clone())),
            Arc::new(Float64Array::from(f_vals.clone())),
            Arc::new(StringArray::from(svc_vals.clone())),
        ],
    )
    .unwrap();

    let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
    w.push_batch(batch, sources.clone(), None).unwrap();
    let bytes = Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());

    // 1. Test `VixDocsV4Shared` decoupling & zero-open-RTT cache rebinding onto a fresh source.
    let shared = {
        let src1 = CountingRangeSource::new(bytes.clone());
        let r1 = VixDocsV4::open_ranged(Arc::clone(&src1) as Arc<dyn VixRangeSource>).unwrap();
        // Warm `svc` page table and Stripe 0 `source_dir_v4` on r1.
        let _ = r1.read_column_rows("svc", &[0, 100]).unwrap();
        let _ = r1
            .read_source_rows(&[0, 100], &VixV4ScanOptions::default())
            .unwrap();
        r1.shared()
        // r1 + src1 dropped here!
    };
    let src2 = CountingRangeSource::new(bytes.clone());
    let r2 = VixDocsV4::from_shared(Arc::clone(&shared), Arc::clone(&src2) as Arc<dyn VixRangeSource>);
    assert_eq!(src2.fetches(), 0, "from_shared must perform 0 RTTs on open");
    let pt_svc_arr = r2.read_column_rows("svc", &[1, 500]).unwrap();
    let pt_svc = pt_svc_arr.as_any().downcast_ref::<StringViewArray>().unwrap();
    let pt_src = r2
        .read_source_rows(&[1, 500], &VixV4ScanOptions::default())
        .unwrap();
    assert_eq!(pt_svc.value(0), svc_vals[1].as_deref().unwrap());
    assert_eq!(pt_src[1], sources[500]);

    // 2. Test 16 concurrent multi-file scans with `decode_threads = 0` + error-path RAII cleanup.
    std::thread::scope(|s| {
        let mut handles = Vec::new();
        for tid in 0..16usize {
            let sh = Arc::clone(&shared);
            let b = bytes.clone();
            handles.push(s.spawn(move || {
                let r = VixDocsV4::from_shared(sh, CountingRangeSource::new(b));
                if tid == 15 {
                    // Early error in callback must cleanly decrement ACTIVE_V4_SCANS!
                    let err = r.scan_page_range(
                        0..r.page_count(),
                        &[TIMESTAMP_COL_NAME, "svc"],
                        None,
                        None,
                        &[],
                        &[],
                        &VixV4ScanOptions::default(),
                        &mut |_| Err(VixError::Malformed("intentional early abort".into())),
                    );
                    assert!(err.is_err());
                    return 0usize;
                }
                let mut rows = 0usize;
                r.scan_page_range(
                    0..r.page_count(),
                    &[TIMESTAMP_COL_NAME, "i_edge", "svc"],
                    None,
                    None,
                    &[],
                    &[],
                    &VixV4ScanOptions::default(),
                    &mut |batch| {
                        rows += batch.num_rows();
                        Ok(())
                    },
                )
                .unwrap();
                rows
            }));
        }
        for (tid, h) in handles.into_iter().enumerate() {
            let rows = h.join().unwrap();
            if tid < 15 {
                assert_eq!(rows, n);
            }
        }
    });
    assert_eq!(
        crate::v4::reader::active_v4_scans_for_test(),
        0,
        "ACTIVE_V4_SCANS must return to 0 after concurrent scans and early errors"
    );

    // 3. Hoisted numeric bound edge cases & DictUtf8 filter+projection zero-copy reuse!
    let count_with_bound = |col: &str, bound: ColumnBound| -> usize {
        let mut cnt = 0usize;
        r2.scan_page_range(
            0..r2.page_count(),
            &[col],
            None,
            None,
            &[bound],
            &[],
            &VixV4ScanOptions::default(),
            &mut |b| {
                cnt += b.num_rows();
                Ok(())
            },
        )
        .unwrap();
        cnt
    };
    // Int64 edge bounds: > i64::MAX -> 0; < i64::MIN -> 0; >= i64::MIN && <= i64::MAX -> all non-null
    assert_eq!(
        count_with_bound(
            "i_edge",
            ColumnBound {
                column: "i_edge".into(),
                min: Some((BoundValue::I64(i64::MAX), false)),
                max: None,
            }
        ),
        0
    );
    assert_eq!(
        count_with_bound(
            "i_edge",
            ColumnBound {
                column: "i_edge".into(),
                min: None,
                max: Some((BoundValue::I64(i64::MIN), false)),
            }
        ),
        0
    );
    assert_eq!(
        count_with_bound(
            "i_edge",
            ColumnBound {
                column: "i_edge".into(),
                min: Some((BoundValue::I64(i64::MIN), true)),
                max: Some((BoundValue::I64(i64::MAX), true)),
            }
        ),
        i_vals.iter().filter(|v| v.is_some()).count()
    );

    // UInt64 edge bounds: > u64::MAX -> 0; <= -1 -> 0; >= -1 -> all non-null; < 0 -> 0
    assert_eq!(
        count_with_bound(
            "u_edge",
            ColumnBound {
                column: "u_edge".into(),
                min: Some((BoundValue::U64(u64::MAX), false)),
                max: None,
            }
        ),
        0
    );
    assert_eq!(
        count_with_bound(
            "u_edge",
            ColumnBound {
                column: "u_edge".into(),
                min: None,
                max: Some((BoundValue::I64(-1), true)),
            }
        ),
        0
    );
    assert_eq!(
        count_with_bound(
            "u_edge",
            ColumnBound {
                column: "u_edge".into(),
                min: Some((BoundValue::I64(-1), true)),
                max: None,
            }
        ),
        u_vals.iter().filter(|v| v.is_some()).count()
    );

    // Float64 edge bounds: NaN must be excluded from `>= -inf && <= +inf` and `> 0.0`!
    assert_eq!(
        count_with_bound(
            "f_edge",
            ColumnBound {
                column: "f_edge".into(),
                min: Some((BoundValue::F64(f64::NEG_INFINITY), true)),
                max: Some((BoundValue::F64(f64::INFINITY), true)),
            }
        ),
        f_vals
            .iter()
            .filter(|v| v.is_some_and(|x| !x.is_nan()))
            .count()
    );
    assert_eq!(
        count_with_bound(
            "f_edge",
            ColumnBound {
                column: "f_edge".into(),
                min: Some((BoundValue::F64(0.0), false)),
                max: Some((BoundValue::F64(100.0), false)),
            }
        ),
        f_vals
            .iter()
            .filter(|v| v.is_some_and(|x| x > 0.0 && x < 100.0))
            .count()
    );

    // DictUtf8 column used as BOTH filter bound AND projection -> zero-copy StringViewArray reuse!
    let mut matched_svcs = Vec::new();
    r2.scan_page_range(
        0..r2.page_count(),
        &["svc"],
        None,
        None,
        &[ColumnBound {
            column: "svc".into(),
            min: Some((BoundValue::Str("service-long-name-02".into()), true)),
            max: Some((BoundValue::Str("service-long-name-02".into()), true)),
        }],
        &[],
        &VixV4ScanOptions::default(),
        &mut |b| {
            let a = b
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            for i in 0..a.len() {
                matched_svcs.push(a.value(i).to_string());
            }
            Ok(())
        },
    )
    .unwrap();
    let expected_svc_cnt = svc_vals
        .iter()
        .filter(|v| v.as_deref() == Some("service-long-name-02"))
        .count();
    assert_eq!(matched_svcs.len(), expected_svc_cnt);
    assert!(matched_svcs.iter().all(|s| s == "service-long-name-02"));
}

#[test]
fn v4_regex_pushdown_sparse_mask_and_progressive_concat_waves() {
    // 64K rows (8 pages) covering all 5 string codecs:
    // AllNull (`all_null`), Constant (`const_col`), DictUtf8 (`dict_col`),
    // Sparse (`sparse_col`), and Zstd1Utf8 (`body`), plus large `_source` payloads.
    let n = 65_536usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("all_null", DataType::Utf8, true),
        Field::new("const_col", DataType::Utf8, true),
        Field::new("dict_col", DataType::Utf8, true),
        Field::new("sparse_col", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
    ]));
    let ts: Vec<i64> = (0..n).map(|i| 1_796_500_000_000_000 - (i as i64) * 50).collect();
    let all_null: Vec<Option<&str>> = vec![None; n];
    let const_col: Vec<Option<&str>> = (0..n)
        .map(|i| (i % 13 != 0).then_some("obs-querier-steady"))
        .collect();
    let dict_col: Vec<Option<String>> = (0..n)
        .map(|i| (i % 9 != 0).then(|| format!("svc-{:02}", i % 5)))
        .collect();
    let sparse_col: Vec<Option<String>> = (0..n)
        .map(|i| (i % 1024 == 7).then(|| format!("rare-code-{}", i / 1024)))
        .collect();
    let body: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i % 17 == 0 {
                None
            } else if i == 12 || i == 40_005 {
                Some(format!("flight->search: stream end, is_super: false, took: {} ms", 1234 + i))
            } else if i % 100 == 3 {
                Some(format!("request failed with I/O TimeOut on shard {i}"))
            } else {
                Some(format!("flight->search: stream end, is_super: false, took: {} ms row={i}", i % 999))
            }
        })
        .collect();
    let pad = "x".repeat(1200);
    let sources: Vec<String> = (0..n)
        .map(|i| format!("{{\"_timestamp\":{},\"row\":{i},\"pad\":\"{pad}\"}}", ts[i]))
        .collect();

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts.clone())),
            Arc::new(StringArray::from(all_null)),
            Arc::new(StringArray::from(const_col.clone())),
            Arc::new(StringArray::from(dict_col.clone())),
            Arc::new(StringArray::from(sparse_col.clone())),
            Arc::new(StringArray::from(body.clone())),
        ],
    )
    .unwrap();
    let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
    w.push_batch(batch, sources.clone(), None).unwrap();
    let bytes = Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());

    let re_slow = Arc::new(regex::Regex::new("stream end.*took: [0-9]{4,} ms").unwrap());
    let re_svc = Arc::new(regex::Regex::new("^svc-0[13]$").unwrap());
    let re_const = Arc::new(regex::Regex::new("querier").unwrap());
    let re_sparse = Arc::new(regex::Regex::new("rare-code-[0-9]+").unwrap());

    // 1. Verify regex match + negated regex across all 5 codecs with NULL rejection!
    let rdr = VixDocsV4::open(bytes.clone()).unwrap();
    assert!(
        rdr.eval_str_predicate_rows(
            &VixV4StrPredicate::regex("all_null", ".*", Arc::clone(&re_const), false),
            0..rdr.page_count(),
            None,
            &VixV4ScanOptions::default(),
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        rdr.eval_str_predicate_rows(
            &VixV4StrPredicate::regex("all_null", ".*", Arc::clone(&re_const), true),
            0..rdr.page_count(),
            None,
            &VixV4ScanOptions::default(),
        )
        .unwrap()
        .is_empty()
    );
    let const_hits = rdr
        .eval_str_predicate_rows(
            &VixV4StrPredicate::regex("const_col", "querier", Arc::clone(&re_const), false),
            0..rdr.page_count(),
            None,
            &VixV4ScanOptions::default(),
        )
        .unwrap();
    assert_eq!(const_hits.len(), const_col.iter().filter(|v| v.is_some()).count());
    let dict_not_hits = rdr
        .eval_str_predicate_rows(
            &VixV4StrPredicate::regex("dict_col", "^svc-0[13]$", Arc::clone(&re_svc), true),
            0..rdr.page_count(),
            None,
            &VixV4ScanOptions::default(),
        )
        .unwrap();
    let exp_dict_not: Vec<u64> = (0..n as u64)
        .filter(|&i| dict_col[i as usize].as_deref().is_some_and(|s| !re_svc.is_match(s)))
        .collect();
    assert_eq!(dict_not_hits, exp_dict_not);
    let sparse_hits = rdr
        .eval_str_predicate_rows(
            &VixV4StrPredicate::regex("sparse_col", "rare-code-[0-9]+", re_sparse, false),
            0..rdr.page_count(),
            None,
            &VixV4ScanOptions::default(),
        )
        .unwrap();
    let exp_sparse: Vec<u64> = (0..n as u64).filter(|&i| sparse_col[i as usize].is_some()).collect();
    assert_eq!(sparse_hits, exp_sparse);

    // 2. Verify sparse `active_mask` combined with case-insensitive substring (`P4a` shape)
    //    AND regex (`P7` shape)!
    let sparse_sel: Vec<u64> = (0..n as u64).filter(|&i| i % 50 == 3 || i == 12 || i == 40_005).collect();
    let mut ci_got = Vec::new();
    rdr.scan_page_range(
        0..rdr.page_count(),
        &[TIMESTAMP_COL_NAME],
        Some(&sparse_sel),
        None,
        &[],
        &[VixV4StrPredicate::substring("body", "i/o timeout", true)],
        &VixV4ScanOptions::default(),
        &mut |b| {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..a.len() {
                ci_got.push(a.value(i));
            }
            Ok(())
        },
    )
    .unwrap();
    let exp_ci: Vec<i64> = sparse_sel
        .iter()
        .copied()
        .filter(|&i| {
            body[i as usize]
                .as_deref()
                .is_some_and(|s| s.to_ascii_lowercase().contains("i/o timeout"))
        })
        .map(|i| ts[i as usize])
        .collect();
    assert_eq!(ci_got, exp_ci);

    // 3. Concat 2-file passthrough merge -> `re_match` on `body` MUST skip `_source` IO on
    //    0-hit pages AND ramp waves progressively (dramatically fewer fetches than 16 serial pages)!
    let v4_a = VixDocsV4::open(bytes.clone()).unwrap();
    let v4_b = VixDocsV4::open(bytes.clone()).unwrap();
    let merged = crate::v4::writer::merge_v4_passthrough(&[v4_a, v4_b], None).unwrap();
    let merged_bytes = Bytes::from(merged.output.to_bytes().unwrap());
    let counting = CountingRangeSource::new(merged_bytes.clone());
    let docs = crate::VixDocs::open_ranged(Arc::clone(&counting) as Arc<dyn VixRangeSource>).unwrap();
    let bytes_before = counting.bytes();
    let fetches_before = counting.fetches();
    let mut merged_ts = Vec::new();
    docs.scan_docs_ts_desc_merged_selection_owned_with_str_preds(
        Some(&[TIMESTAMP_COL_NAME.to_string(), SOURCE_COL_NAME.to_string()]),
        None,
        None,
        &[],
        &[VixV4StrPredicate::regex(
            "body",
            "stream end.*took: [0-9]{4,} ms",
            Arc::clone(&re_slow),
            false,
        )],
        None,
        &mut || Ok(Arc::new(())),
        &mut |b| {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..a.len() {
                merged_ts.push(a.value(i));
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(merged_ts, vec![ts[12], ts[12], ts[40_005], ts[40_005]]);
    let scan_bytes = counting.bytes() - bytes_before;
    let scan_fetches = counting.fetches() - fetches_before;
    assert!(
        scan_bytes < merged_bytes.len() / 2,
        "re_match pushdown must skip _source on 0-hit pages: fetched {scan_bytes} vs merged {}",
        merged_bytes.len()
    );
    // 16 total pages across 2 regions -> progressive 4 -> 8 waves should stay far below 16!
    assert!(
        scan_fetches <= 12,
        "progressive waves on Concat must avoid 1-page-at-a-time RTTs (got {scan_fetches} fetches)"
    );
}

#[test]
fn v4_empty_file_and_v2_original_dir_roundtrip() {
    // 1. Empty v2 file (0 rows, 0 stripes, 0 pages).
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("msg", DataType::Utf8, true),
    ]));
    let w_empty = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
    let empty_bytes = Bytes::from(w_empty.finish().unwrap().output.to_bytes().unwrap());
    let r_empty = VixDocsV4::open_ranged(
        CountingRangeSource::new(empty_bytes) as Arc<dyn VixRangeSource>
    )
    .unwrap();
    assert_eq!(r_empty.meta().meta_version, META_VERSION_V2);
    assert_eq!(r_empty.row_count(), 0);
    let mut seen_batches = 0usize;
    r_empty
        .scan_page_range(
            0..r_empty.page_count(),
            &[TIMESTAMP_COL_NAME, "msg", SOURCE_COL_NAME],
            None,
            None,
            &[],
            &[],
            &VixV4ScanOptions::default(),
            &mut |_| {
                seen_batches += 1;
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(seen_batches, 0);

    // 2. v2 file with `has_original = true` + passthrough merge into v2 -> verify exact original_dir offsets!
    let n = 300usize;
    let ts: Vec<i64> = (0..n).map(|i| 1_796_000_000_000_000 - i as i64).collect();
    let msg: Vec<String> = (0..n).map(|i| format!("m_{i}")).collect();
    let src: Vec<String> = (0..n).map(|i| format!("{{\"m\":\"m_{i}\"}}")).collect();
    let orig: Vec<String> = (0..n).map(|i| format!("RAW_ORIG_{i}")).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts)),
            Arc::new(StringArray::from(msg)),
        ],
    )
    .unwrap();
    let mut w1 = VixV4Writer::new(&schema, VixV4WriteOptions::default(), true).unwrap();
    w1.push_batch(batch.clone(), src.clone(), Some(orig.clone()))
        .unwrap();
    let b1 = Bytes::from(w1.finish().unwrap().output.to_bytes().unwrap());
    let r1 = VixDocsV4::open(b1.clone()).unwrap();
    let orig_blocks_1 = r1.stripe_original_blocks(0).unwrap();
    assert!(!orig_blocks_1.is_empty());
    assert_eq!(orig_blocks_1[0].byte_offset, 0);

    let r1a = VixDocsV4::open(b1.clone()).unwrap();
    let r1b = VixDocsV4::open(b1).unwrap();
    let m_fin =
        merge_v4_passthrough_with_meta_version(&[r1a, r1b], None, META_VERSION_V2).unwrap();
    let m_bytes = Bytes::from(m_fin.output.to_bytes().unwrap());
    let rm = VixDocsV4::open(m_bytes).unwrap();
    let ob0 = rm.stripe_original_blocks(0).unwrap();
    let ob1 = rm.stripe_original_blocks(1).unwrap();
    assert_eq!(ob0[0].byte_offset, 0);
    let end_s0 = ob0.last().unwrap().byte_offset + u64::from(ob0.last().unwrap().comp_len);
    assert!(
        ob1[0].byte_offset >= end_s0,
        "merged stripe 1 original offset {} must follow stripe 0 end {}",
        ob1[0].byte_offset,
        end_s0
    );
}

#[test]
fn v4_lazy_schema_retained_bytes_detached_stripe0_and_vix_reader_seed_sharing() {
    // 1. Wide 500-col v2 file: verify `schema` is built lazily, `retained_bytes()` accounts for
    //    it once touched, and detached `stripe0_source_dir_comp` gives 0-extra-RTT SELECT *
    //    even AFTER `tail_bytes` is released and `VixDocsV4Shared` is rebound to a fresh source!
    let n = 4_096usize;
    let mut fields = vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("svc", DataType::Utf8, true),
    ];
    for k in 0..498 {
        fields.push(Field::new(format!("wide_header_field_{k:04}"), DataType::Utf8, true));
    }
    let schema = Arc::new(Schema::new(fields));
    let ts: Vec<i64> = (0..n).map(|i| 1_796_400_000_000_000 - i as i64).collect();
    let svc: Vec<String> = (0..n).map(|i| format!("svc-{}", i % 8)).collect();
    let sources: Vec<String> = (0..n)
        .map(|i| format!("{{\"_timestamp\":{},\"svc\":\"{}\"}}", ts[i], svc[i]))
        .collect();
    let mut cols: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(Int64Array::from(ts.clone())),
        Arc::new(StringArray::from(svc.clone())),
    ];
    let all_null = arrow::array::new_null_array(&DataType::Utf8, n);
    for _ in 0..498 {
        cols.push(Arc::clone(&all_null));
    }
    let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();

    let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
    w.push_batch(batch.clone(), sources.clone(), None).unwrap();
    let fin = w.finish().unwrap();
    let data_bytes = Bytes::from(fin.output.to_bytes().unwrap());

    // Build a matching `.vxi` v2 sidecar so we can test `VixReader` bidirectional sharing!
    let mut idx_opts = crate::VixWriterOptions::default();
    idx_opts.docs_passthrough = true;
    idx_opts.vxi_v2 = true;
    let mut iw = crate::VixWriter::new(&schema, idx_opts, false);
    iw.push_batch_with_source_index_only(&batch, &StringArray::from(sources.clone()), None)
        .unwrap();
    iw.set_data_footer(fin.footer_payload);
    iw.set_data_object_bytes(data_bytes.len() as u64);
    let (idx_bytes, _) = iw.finish_index_sidecar(n as u64).unwrap();
    let idx_bytes = Bytes::from(idx_bytes);

    // Open on source #1 without touching `schema()` or `_source` -> verify lazy schema & accurate accounting.
    let shared = {
        let src1 = CountingRangeSource::new(data_bytes.clone());
        let v4 = VixDocsV4::open_ranged(Arc::clone(&src1) as Arc<dyn VixRangeSource>).unwrap();
        assert_eq!(src1.fetches(), 1);
        let bytes_before_schema = v4.retained_bytes();
        let _ = v4.schema();
        let bytes_after_schema = v4.retained_bytes();
        assert!(
            bytes_after_schema > bytes_before_schema + 20_000,
            "lazy schema must only allocate when touched and be counted in retained_bytes ({bytes_before_schema} -> {bytes_after_schema})"
        );
        v4.shared()
        // Drop `v4` and `src1` (including the 768 KiB `tail_bytes`)!
    };

    // Rebind `shared` to a fresh source #2 (empty `tail_bytes`!) -> SELECT * LIMIT 50 must still
    // decode Stripe 0 `source_dir_v4` with 0 extra RTT via detached `stripe0_source_dir_comp`!
    let src2 = CountingRangeSource::new(data_bytes.clone());
    let v4_rebound = VixDocsV4::from_shared(
        Arc::clone(&shared),
        Arc::clone(&src2) as Arc<dyn VixRangeSource>,
    );
    let mut got_src = Vec::new();
    v4_rebound
        .scan_page_range(
            0..v4_rebound.page_count(),
            &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
            None,
            None,
            &[],
            &[],
            &VixV4ScanOptions {
                limit: Some(50),
                ..Default::default()
            },
            &mut |b| {
                let s = b
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                for i in 0..s.len() {
                    got_src.push(s.value(i).to_string());
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(got_src, sources[..50]);
    assert!(
        src2.fetches() <= 2,
        "rebound VixDocsV4Shared must not pay extra RTT for Stripe 0 source_dir_v4 (got {} fetches)",
        src2.fetches()
    );

    // 2. Test `VixReader` bidirectional sharing:
    // (a) Seed `VixReader` from `shared` -> docs point read incurs 0 data-file open RTT!
    let data_src_a = CountingRangeSource::new(data_bytes.clone());
    let idx_src_a = CountingRangeSource::new(idx_bytes.clone());
    let rdr_a = crate::VixReader::open_ranged_with_index_sidecar_first(
        Arc::clone(&data_src_a) as Arc<dyn VixRangeSource>,
        Some(Arc::clone(&idx_src_a) as Arc<dyn VixRangeSource>),
        true,
    )
    .unwrap();
    assert_eq!(data_src_a.fetches(), 0, "sidecar-first open must not touch data file");
    assert!(rdr_a.v4_docs_shared().is_none());
    rdr_a.seed_v4_docs_shared(Arc::clone(&shared));
    assert!(rdr_a.v4_docs_shared().is_some());
    let pt_a = rdr_a
        .read_docs_columns_rows(&[TIMESTAMP_COL_NAME, SOURCE_COL_NAME], &[0, 25])
        .unwrap();
    assert_eq!(pt_a.num_rows(), 2);
    assert_eq!(
        pt_a.column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(1),
        sources[25]
    );
    // Only `_timestamp` page + `_source` micro-block fetches (0 open tail fetch, 0 source_dir fetch!)
    assert!(
        data_src_a.fetches() <= 2,
        "seeded VixReader docs read must skip data open tail fetch (got {} fetches)",
        data_src_a.fetches()
    );

    // (b) Reverse direction: unseeded `VixReader` lazily opens v4 docs -> releases 768 KiB tail
    //     and exposes `VixDocsV4Shared` for `V4_DOCS_CACHE` / `VixDocsV4::from_shared` reuse!
    let data_src_b = CountingRangeSource::new(data_bytes.clone());
    let idx_src_b = CountingRangeSource::new(idx_bytes);
    let rdr_b = crate::VixReader::open_ranged_with_index_sidecar_first(
        Arc::clone(&data_src_b) as Arc<dyn VixRangeSource>,
        Some(Arc::clone(&idx_src_b) as Arc<dyn VixRangeSource>),
        true,
    )
    .unwrap();
    assert!(rdr_b.v4_docs_shared().is_none());
    let _ = rdr_b.read_docs_column("svc").unwrap();
    let published = rdr_b
        .v4_docs_shared()
        .expect("VixReader must expose VixDocsV4Shared after lazy docs open");
    let src3 = CountingRangeSource::new(data_bytes);
    let v4_from_rdr =
        VixDocsV4::from_shared(published, Arc::clone(&src3) as Arc<dyn VixRangeSource>);
    assert_eq!(src3.fetches(), 0);
    // `svc` page table was ALREADY loaded by `rdr_b` -> reading `svc` via `v4_from_rdr` needs only 1 data fetch!
    let svc_all = v4_from_rdr.read_column_all("svc").unwrap();
    assert_eq!(svc_all.len(), n);
    assert_eq!(
        src3.fetches(),
        1,
        "shared VixDocsV4Shared from VixReader must reuse cached `svc` page table (got {} fetches)",
        src3.fetches()
    );
}

/// Verify direct `DataType::Utf8` (`utf8_as_view = false`) decoding across all UTF-8 codecs
/// (`AllNull`, `Constant`, `DictUtf8`, `Zstd1Utf8`, `Sparse`, and `_source`), sparse row-selection
/// fast paths, and `64 KiB` tight column coalescing gap.
#[test]
fn v4_direct_utf8_sparse_selection_and_tight_gap_parity() {
    assert_eq!(VixV4ScanOptions::default().coalesce_gap_bytes, 64 * 1024);
    let n = 10_000usize; // spans 2 pages (8192 + 1808)
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("const_col", DataType::Utf8, true),
        Field::new("const_null_col", DataType::Utf8, true),
        Field::new("dict_col", DataType::Utf8, true),
        Field::new("zstd_col", DataType::Utf8, true),
        Field::new("sparse_col", DataType::Utf8, true),
        Field::new("all_null_col", DataType::Utf8, true),
        Field::new("const_i64", DataType::Int64, true),
    ]));
    let ts: Vec<i64> = (0..n).map(|i| 10_000_000 - i as i64 * 10).collect();
    let const_col: Vec<Option<&str>> = vec![Some("ACCEPT"); n];
    let const_null_col: Vec<Option<&str>> = (0..n).map(|i| (i % 7 != 0).then_some("CONST-VAL")).collect();
    let dict_col: Vec<Option<String>> = (0..n)
        .map(|i| (i % 13 != 0).then(|| format!("svc-long-name-bucket-{}", i % 8)))
        .collect();
    let zstd_col: Vec<Option<String>> = (0..n)
        .map(|i| (i % 17 != 0).then(|| format!("unique-payload-row-{i:06}-abcdef")))
        .collect();
    let sparse_col: Vec<Option<String>> = (0..n)
        .map(|i| (i % 200 == 0).then(|| format!("rare-event-{i}")))
        .collect();
    let all_null_col: Vec<Option<&str>> = vec![None; n];
    let const_i64: Vec<Option<i64>> = (0..n).map(|i| (i % 5 != 0).then_some(42)).collect();
    let sources: Vec<String> = (0..n).map(|i| format!("{{\"i\":{i},\"a\":\"ACCEPT\"}}")).collect();

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts)),
            Arc::new(StringArray::from(const_col)),
            Arc::new(StringArray::from(const_null_col)),
            Arc::new(StringArray::from(dict_col)),
            Arc::new(StringArray::from(zstd_col)),
            Arc::new(StringArray::from(sparse_col)),
            Arc::new(StringArray::from(all_null_col)),
            Arc::new(Int64Array::from(const_i64)),
        ],
    )
    .unwrap();

    let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
    w.push_batch(batch, sources, None).unwrap();
    let fin = w.finish().unwrap();
    let bytes = Bytes::from(fin.output.to_bytes().unwrap());
    let v4 = VixDocsV4::open_ranged(CountingRangeSource::new(bytes)).unwrap();

    let proj = [
        TIMESTAMP_COL_NAME,
        "const_col",
        "const_null_col",
        "dict_col",
        "zstd_col",
        "sparse_col",
        "all_null_col",
        "const_i64",
        SOURCE_COL_NAME,
    ];
    let extract_str = |arr: &arrow::array::ArrayRef, i: usize| -> Option<String> {
        if arr.is_null(i) {
            return None;
        }
        if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() {
            Some(a.value(i).to_string())
        } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
            Some(a.value(i).to_string())
        } else {
            panic!("unexpected string array type {:?}", arr.data_type());
        }
    };
    let collect_rows = |sel: Option<&[u64]>, lim: Option<usize>, utf8_as_view: bool| -> Vec<RecordBatch> {
        let mut out = Vec::new();
        let opts = VixV4ScanOptions {
            utf8_as_view,
            limit: lim,
            ..Default::default()
        };
        v4.scan_page_range(0..v4.page_count(), &proj, sel, None, &[], &[], &opts, &mut |b| {
            for f in b.schema().fields() {
                if f.name() != TIMESTAMP_COL_NAME && f.name() != "const_i64" {
                    let expected = if utf8_as_view {
                        DataType::Utf8View
                    } else {
                        DataType::Utf8
                    };
                    assert_eq!(f.data_type(), &expected, "col {}", f.name());
                }
            }
            out.push(b);
            Ok(())
        })
        .unwrap();
        out
    };
    let sparse_sel: Vec<u64> = (0..n as u64).step_by(97).collect();
    for (label, sel, lim) in [
        ("full", None, None),
        ("limit_50", None, Some(50)),
        ("sparse_sel", Some(sparse_sel.as_slice()), None),
    ] {
        let bs_view = collect_rows(sel, lim, true);
        let bs_utf8 = collect_rows(sel, lim, false);
        let rows_v: usize = bs_view.iter().map(|b| b.num_rows()).sum();
        let rows_u: usize = bs_utf8.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows_v, rows_u, "{label} row count mismatch");
        assert_eq!(bs_view.len(), bs_utf8.len(), "{label} batch count mismatch");
        for (bv, bu) in bs_view.iter().zip(bs_utf8.iter()) {
            assert_eq!(bv.num_rows(), bu.num_rows());
            for col_i in 0..proj.len() {
                if col_i == 0 || col_i == 7 {
                    assert_eq!(bv.column(col_i).as_ref(), bu.column(col_i).as_ref(), "{label} col {col_i}");
                } else {
                    for r in 0..bv.num_rows() {
                        assert_eq!(
                            extract_str(bv.column(col_i), r),
                            extract_str(bu.column(col_i), r),
                            "{label} col {} row {r}",
                            proj[col_i]
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn v4_interned_wide_meta_lazy_docs_and_compact_single_row_slice() {
    // 1. Wide 1,000-column file: verify interned `ColDirEntry` + boxed stats keeps `retained_bytes`
    //    compact (~56B/col + stats only on non-null cols) and `VixDocs::from_v4` keeps `schema`
    //    unmaterialized during `field_by_name` / `column_non_null_count` lookups!
    let n_cols = 1_000usize;
    let mut fields = Vec::with_capacity(n_cols + 1);
    fields.push(Field::new("_timestamp", DataType::Int64, false));
    for i in 0..n_cols {
        fields.push(Field::new(
            format!("very_long_nested_k8s_attribute_column_name_{i:04}"),
            DataType::Utf8View,
            true,
        ));
    }
    let wide_schema = Arc::new(Schema::new(fields));
    let mut cols: Vec<Arc<dyn Array>> = Vec::with_capacity(n_cols + 1);
    cols.push(Arc::new(Int64Array::from(vec![1000i64, 999, 998])));
    for i in 0..n_cols {
        if i < 5 {
            cols.push(Arc::new(StringViewArray::from(vec![
                Some("v"),
                None,
                Some("v"),
            ])));
        } else {
            cols.push(Arc::new(StringViewArray::from(vec![None::<&str>; 3])));
        }
    }
    let wide_batch = RecordBatch::try_new(Arc::clone(&wide_schema), cols).unwrap();
    let mut w = VixV4Writer::new(&wide_schema, VixV4WriteOptions::default(), false).unwrap();
    w.push_batch(wide_batch, vec!["{}".to_string(); 3], None)
        .unwrap();
    let wide_bytes = Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());
    let v4_wide = Arc::new(VixDocsV4::open(wide_bytes).unwrap());
    let retained_before = v4_wide.retained_bytes();
    assert!(
        retained_before < 120 * 1024,
        "expected compact interned retained_bytes < 120 KiB for 1,000-col file, got {retained_before}"
    );
    let docs = crate::VixDocs::from_v4(Arc::clone(&v4_wide));
    assert!(docs.has_column_presence());
    assert_eq!(
        docs.column_non_null_count("very_long_nested_k8s_attribute_column_name_0000"),
        Some(Some(2))
    );
    assert_eq!(
        docs.column_non_null_count("very_long_nested_k8s_attribute_column_name_0500"),
        Some(Some(0))
    );
    assert!(
        docs.field_by_name("very_long_nested_k8s_attribute_column_name_0500")
            .is_some()
    );
    assert!(docs.field_by_name("nonexistent_col").is_none());
    assert_eq!(
        v4_wide.retained_bytes(),
        retained_before,
        "VixDocs::from_v4 or field_by_name eagerly materialized v4 Arrow Schema!"
    );

    // 2. Single-row sparse selection (`s.len() == 1`) on an 8,192-row long-string Zstd1Utf8 page
    //    must compact via `Take` instead of decoding all 8,192 rows and pinning a ~4 MiB buffer!
    let page_rows = 8_192usize;
    let body_schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("body", DataType::Utf8View, true),
    ]));
    let ts: Vec<i64> = (0..page_rows).map(|i| 2_000_000 - i as i64).collect();
    let pad = "x".repeat(480);
    let bodies: Vec<String> = (0..page_rows)
        .map(|i| format!("row-{i:05}-{pad}"))
        .collect();
    let body_batch = RecordBatch::try_new(
        Arc::clone(&body_schema),
        vec![
            Arc::new(Int64Array::from(ts)),
            Arc::new(StringViewArray::from(
                bodies.iter().map(|s| Some(s.as_str())).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let mut bw = VixV4Writer::new(&body_schema, VixV4WriteOptions::default(), false).unwrap();
    bw.push_batch(body_batch, vec!["{}".to_string(); page_rows], None)
        .unwrap();
    let body_bytes = Bytes::from(bw.finish().unwrap().output.to_bytes().unwrap());
    let v4_body = VixDocsV4::open(body_bytes).unwrap();
    let mut out_batches = Vec::new();
    let single_sel = [4096u64];
    v4_body
        .scan_page_range(
            0..v4_body.page_count(),
            &["body"],
            Some(&single_sel),
            None,
            &[],
            &[],
            &VixV4ScanOptions::default(),
            &mut |b| {
                out_batches.push(b);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(out_batches.len(), 1);
    assert_eq!(out_batches[0].num_rows(), 1);
    let mem = out_batches[0].get_array_memory_size();
    assert!(
        mem < 32 * 1024,
        "single-row sparse match retained huge page buffer ({mem} bytes; expected < 32 KiB)"
    );
    let s = out_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap()
        .value(0);
    assert_eq!(s, bodies[4096]);
}

#[test]
fn v4_partial_agg_selection_on_non_uniform_merged_concat_pages() {
    // Passthrough-merge two files whose page 0 has 384 rows (< 8,192) and page 1 has 500 rows:
    // reproduces the exact non-uniform `page_row_starts` layout that panicked on P3 when
    // `doc_id / page_rows` was used instead of `locate_page(doc_id)`.
    let make_file = |n: usize, op: &str, dur_base: i64| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("operation_name", DataType::Utf8View, true),
            Field::new("span_status", DataType::Utf8View, true),
            Field::new("duration", DataType::Int64, true),
        ]));
        let ts: Vec<i64> = (0..n).map(|i| 1_700_000_000_000_000 - i as i64).collect();
        let ops = vec![Some(op); n];
        let sts: Vec<Option<&str>> = (0..n)
            .map(|i| if i % 2 == 0 { Some("UNSET") } else { Some("ERROR") })
            .collect();
        let durs: Vec<i64> = (0..n).map(|i| dur_base + i as i64).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringViewArray::from(ops)),
                Arc::new(StringViewArray::from(sts)),
                Arc::new(Int64Array::from(durs)),
            ],
        )
        .unwrap();
        let mut w = VixV4Writer::new(&schema, VixV4WriteOptions::default(), false).unwrap();
        w.push_batch(batch, vec!["{}".to_string(); n], None).unwrap();
        let bytes = Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());
        VixDocsV4::open(bytes).unwrap()
    };
    let f1 = make_file(384, "op_a", 100);
    let f2 = make_file(500, "op_b", 1_000);
    let merged = merge_v4_passthrough(&[f1, f2], None).unwrap();
    let dm = VixDocsV4::open(Bytes::from(merged.output.to_bytes().unwrap())).unwrap();
    assert_eq!(dm.meta().zones.len(), 2);
    assert_eq!(dm.meta().zones[0].row_count, 384);
    assert_eq!(dm.meta().zones[1].row_count, 500);

    // Selection includes doc_ids >= 384 (page 1) and < 8,192 (which `doc_id / 8192` misrouted to page 0!).
    let sel: Vec<u64> = vec![0, 383, 384, 385, 500, 883];
    let keys = vec![
        V4GroupKeySpec {
            column: "operation_name".into(),
            kind: V4GroupKeyKind::Utf8,
        },
        V4GroupKeySpec {
            column: "span_status".into(),
            kind: V4GroupKeyKind::Utf8,
        },
    ];
    let aggs = vec![
        V4AggExprSpec::CountAll,
        V4AggExprSpec::AvgF64 {
            col: "duration".into(),
        },
    ];
    let mut table = V4AggTable::new(&keys, &aggs);
    let mut noop = NoopF64Sink;
    let q = V4AggQuery {
        keys: &keys,
        aggs: &aggs,
        page_range: 0..dm.page_count(),
        timestamp_filter: None,
        column_bounds: &[],
        str_predicates: &[],
        selection: Some(&sel),
    };
    let outcome = dm.partial_aggregate_into(&q, &mut table, &mut noop).unwrap();
    assert_eq!(outcome, V4AggOutcome::Completed);
    let V4AggColState::Count(cnts) = &table.agg_cols[0] else {
        panic!("expected Count");
    };
    assert_eq!(cnts.iter().sum::<u64>(), sel.len() as u64);
}

#[test]
fn v4_review_fixes_dedup_sel_two_phase_agg_and_step5b_byte_cap() {
    // 1. Item 4: duplicate / unsorted doc_ids in `partial_aggregate_into` must be deduplicated!
    let tiny_schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("svc", DataType::Utf8View, true),
    ]));
    let tiny_batch = RecordBatch::try_new(
        Arc::clone(&tiny_schema),
        vec![
            Arc::new(Int64Array::from(vec![100i64, 99, 98, 97])),
            Arc::new(StringViewArray::from(vec![
                Some("a"),
                Some("a"),
                Some("b"),
                Some("b"),
            ])),
        ],
    )
    .unwrap();
    let mut tw = VixV4Writer::new(&tiny_schema, VixV4WriteOptions::default(), false).unwrap();
    tw.push_batch(tiny_batch, vec!["{}".to_string(); 4], None)
        .unwrap();
    let tv4 = VixDocsV4::open(Bytes::from(tw.finish().unwrap().output.to_bytes().unwrap())).unwrap();
    let dup_sel = [1u64, 0, 0, 0, 1];
    let keys = vec![V4GroupKeySpec {
        column: "svc".into(),
        kind: V4GroupKeyKind::Utf8,
    }];
    let aggs = vec![V4AggExprSpec::CountAll];
    let mut tbl = V4AggTable::new(&keys, &aggs);
    let mut noop = NoopF64Sink;
    tv4.partial_aggregate_into(
        &V4AggQuery {
            keys: &keys,
            aggs: &aggs,
            page_range: 0..tv4.page_count(),
            timestamp_filter: None,
            column_bounds: &[],
            str_predicates: &[],
            selection: Some(&dup_sel),
        },
        &mut tbl,
        &mut noop,
    )
    .unwrap();
    let V4AggColState::Count(cnts) = &tbl.agg_cols[0] else {
        unreachable!()
    };
    assert_eq!(cnts.iter().sum::<u64>(), 2, "duplicate selection must dedup to 2 rows");

    // 2. Item 8: selective `column_bounds` in `v4::agg` uses 64 KiB gap + two-phase late fetch
    //    (skipping `action`/`bytes` on the 15/16 pages where `dstport=443` has 0 matching rows).
    struct GapAwareSource {
        data: Bytes,
        coalesced_bytes: AtomicUsize,
        max_wave_bytes: AtomicUsize,
    }
    impl VixRangeSource for GapAwareSource {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }
        fn fetch(&self, range: std::ops::Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            self.coalesced_bytes
                .fetch_add((range.end - range.start) as usize, Ordering::Relaxed);
            futures::future::ready(Ok(self
                .data
                .slice(range.start as usize..range.end as usize)))
            .boxed()
        }
        fn fetch_many_sparse(
            &self,
            ranges: Vec<std::ops::Range<u64>>,
            max_gap: u64,
        ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
            let mut sorted = ranges.clone();
            sorted.sort_by_key(|r| r.start);
            let mut coalesced = 0usize;
            if let Some(first) = sorted.first() {
                let (mut s, mut e) = (first.start, first.end);
                for r in &sorted[1..] {
                    if r.start <= e.saturating_add(max_gap) {
                        e = e.max(r.end);
                    } else {
                        coalesced += (e - s) as usize;
                        s = r.start;
                        e = r.end;
                    }
                }
                coalesced += (e - s) as usize;
            }
            self.coalesced_bytes.fetch_add(coalesced, Ordering::Relaxed);
            self.max_wave_bytes.fetch_max(coalesced, Ordering::Relaxed);
            let out = ranges
                .into_iter()
                .map(|r| self.data.slice(r.start as usize..r.end as usize))
                .collect();
            futures::future::ready(Ok(out)).boxed()
        }
    }

    let rows8 = 8_192 * 16;
    let pad = "A".repeat(20);
    let s8 = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("action", DataType::Utf8View, true),
        Field::new("b_fill", DataType::Utf8View, true),
        Field::new("bytes", DataType::Int64, true),
        Field::new("c_fill", DataType::Utf8View, true),
        Field::new("dstport", DataType::Int64, true),
    ]));
    let b8 = RecordBatch::try_new(
        Arc::clone(&s8),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..rows8).map(|i| 1_700_000_000_000i64 - i as i64),
            )),
            Arc::new(StringViewArray::from(
                (0..rows8)
                    .map(|i| if i % 10 == 0 { Some("REJECT") } else { Some("ACCEPT") })
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringViewArray::from(
                (0..rows8)
                    .map(|i| format!("bf_{i:08x}_{pad}"))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from_iter_values(
                (0..rows8).map(|i| (i * 17) as i64 % 65536),
            )),
            Arc::new(StringViewArray::from(
                (0..rows8)
                    .map(|i| format!("cf_{i:08x}_{pad}"))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from_iter_values((0..rows8).map(|i| {
                let p = i / 8192;
                let r = i % 8192;
                if r == 0 {
                    80
                } else if r == 1 {
                    8080
                } else if p == 0 && r < 100 {
                    443
                } else {
                    8080
                }
            }))),
        ],
    )
    .unwrap();
    let mut w8 = VixV4Writer::new(&s8, VixV4WriteOptions::default(), false).unwrap();
    w8.push_batch(b8, vec!["{}".to_string(); rows8], None).unwrap();
    let f8 = Bytes::from(w8.finish().unwrap().output.to_bytes().unwrap());
    let bound = ColumnBound {
        column: "dstport".into(),
        min: Some((BoundValue::I64(443), true)),
        max: Some((BoundValue::I64(443), true)),
    };
    let src_agg = Arc::new(GapAwareSource {
        data: f8.clone(),
        coalesced_bytes: AtomicUsize::new(0),
        max_wave_bytes: AtomicUsize::new(0),
    });
    let v4_agg = VixDocsV4::open_ranged(Arc::clone(&src_agg) as Arc<dyn VixRangeSource>).unwrap();
    let open_b = src_agg.coalesced_bytes.load(Ordering::Relaxed);
    let k8 = vec![V4GroupKeySpec {
        column: "action".into(),
        kind: V4GroupKeyKind::Utf8,
    }];
    let a8 = vec![
        V4AggExprSpec::CountAll,
        V4AggExprSpec::SumI64 { col: "bytes".into() },
    ];
    let mut t8 = V4AggTable::new(&k8, &a8);
    v4_agg
        .partial_aggregate_into(
            &V4AggQuery {
                keys: &k8,
                aggs: &a8,
                page_range: 0..v4_agg.page_count(),
                timestamp_filter: None,
                column_bounds: std::slice::from_ref(&bound),
                str_predicates: &[],
                selection: None,
            },
            &mut t8,
            &mut noop,
        )
        .unwrap();
    let agg_io = src_agg.coalesced_bytes.load(Ordering::Relaxed) - open_b;
    assert!(
        agg_io < 48 * 1024,
        "two-phase v4::agg with 64KiB gap should fetch < 48 KiB on 1/16 matching pages, fetched {agg_io} B"
    );
    let V4AggColState::Count(c8) = &t8.agg_cols[0] else {
        unreachable!()
    };
    assert_eq!(c8.iter().sum::<u64>(), 98); // r in 2..100 on page 0

    // 3. Item 10: narrow `str_filter_cols` (`level`) + wide projected column (`body`) must cap
    //    Step 5b `fetch_many` waves to <= 6 MiB (solo) + 1 page slack instead of bursting > 12 MiB!
    let pages10 = 96usize;
    let rows10 = pages10 * 8_192;
    let pad10 = "Z".repeat(400);
    let s10 = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("level", DataType::Utf8View, true),
        Field::new("body", DataType::Utf8View, true),
    ]));
    let mut x = 0x9e3779b97f4a7c15u64;
    let mut bodies = Vec::with_capacity(rows10);
    for i in 0..rows10 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        bodies.push(format!("req_{i:07}_{x:016x}_{:016x}_{pad10}", x.wrapping_mul(31)));
    }
    let b10 = RecordBatch::try_new(
        Arc::clone(&s10),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..rows10).map(|i| 1_700_000_000_000i64 - i as i64),
            )),
            Arc::new(StringViewArray::from(
                (0..rows10)
                    .map(|i| if i % 2 == 0 { Some("error") } else { Some("info") })
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringViewArray::from(
                bodies.iter().map(|s| Some(s.as_str())).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let mut w10 = VixV4Writer::new(&s10, VixV4WriteOptions::default(), false).unwrap();
    w10.push_batch(b10, vec!["{}".to_string(); rows10], None)
        .unwrap();
    let f10 = Bytes::from(w10.finish().unwrap().output.to_bytes().unwrap());
    let src10 = Arc::new(GapAwareSource {
        data: f10,
        coalesced_bytes: AtomicUsize::new(0),
        max_wave_bytes: AtomicUsize::new(0),
    });
    let v4_10 = VixDocsV4::open_ranged(Arc::clone(&src10) as Arc<dyn VixRangeSource>).unwrap();
    src10.max_wave_bytes.store(0, Ordering::Relaxed);
    let pred = VixV4StrPredicate::substring("level", "err", false);
    let mut matched = 0usize;
    v4_10
        .scan_page_range(
            0..v4_10.page_count(),
            &["level", "body"],
            None,
            None,
            &[],
            &[pred],
            &VixV4ScanOptions::default(),
            &mut |b| {
                matched += b.num_rows();
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(matched, rows10 / 2);
    let max_w = src10.max_wave_bytes.load(Ordering::Relaxed);
    assert!(
        max_w <= 7 * 1024 * 1024,
        "Step 5b wave burst exceeded 7 MiB cap: got {:.2} MiB",
        max_w as f64 / (1024.0 * 1024.0)
    );
}

#[test]
fn v4_scan_page_range_gated_and_shared_all_null_arrays() {
    let page_rows = 1_024usize;
    let total_rows = page_rows * 3; // 3 full v4 pages
    let mut fields = vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("msg", DataType::Utf8, true),
    ];
    for i in 0..32 {
        fields.push(Field::new(format!("null_s_{i}"), DataType::Utf8, true));
        fields.push(Field::new(format!("null_i_{i}"), DataType::Int64, true));
    }
    let schema = Arc::new(Schema::new(fields));
    let ts: Vec<i64> = (0..total_rows).map(|i| 10_000_000 - i as i64).collect();
    let msgs: Vec<String> = (0..total_rows).map(|i| format!("row-{i}")).collect();
    let mut cols: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(ts)),
        Arc::new(StringArray::from(msgs)),
    ];
    for _ in 0..32 {
        cols.push(arrow::array::new_null_array(&DataType::Utf8, total_rows));
        cols.push(arrow::array::new_null_array(&DataType::Int64, total_rows));
    }
    let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();
    let sources: Vec<String> = (0..total_rows)
        .map(|i| format!("{{\"msg\":\"row-{i}\"}}"))
        .collect();

    let mut writer = VixV4Writer::new(
        &schema,
        VixV4WriteOptions {
            page_rows,
            stripe_pages: 2,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    writer.push_batch(batch, sources, None).unwrap();
    let bytes = Bytes::from(writer.finish().unwrap().output.to_bytes().unwrap());
    let reader = VixDocsV4::open(bytes).unwrap();
    assert_eq!(reader.page_count(), 3);

    let mut proj: Vec<String> = vec![
        TIMESTAMP_COL_NAME.to_string(),
        SOURCE_COL_NAME.to_string(),
        "msg".to_string(),
    ];
    for i in 0..32 {
        proj.push(format!("null_s_{i}"));
        proj.push(format!("null_i_{i}"));
    }
    let proj_refs: Vec<&str> = proj.iter().map(String::as_str).collect();
    let opts = VixV4ScanOptions {
        decode_threads: 1,
        io_wave_pages: 1,
        max_wave_pages: 1,
        utf8_as_view: false,
        ..Default::default()
    };

    let before_calls = AtomicUsize::new(0);
    let batches_seen = AtomicUsize::new(0);
    let mut total_seen = 0usize;
    reader
        .scan_page_range_gated(
            0..reader.page_count(),
            &proj_refs,
            &opts,
            &mut || {
                let prev_before = before_calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(
                    prev_before,
                    batches_seen.load(Ordering::Relaxed),
                    "on_before_wave must run strictly once before each 1-page decode"
                );
                Ok(())
            },
            &mut |b| {
                batches_seen.fetch_add(1, Ordering::Relaxed);
                total_seen += b.num_rows();
                assert_eq!(b.column(1).data_type(), &DataType::Utf8);
                assert_eq!(b.column(2).data_type(), &DataType::Utf8);
                let first_null_s = b.column(3);
                let first_null_i = b.column(4);
                for i in 1..32 {
                    assert!(
                        Arc::ptr_eq(first_null_s, b.column(3 + i * 2)),
                        "AllNull Utf8 columns in a page should share one Arc"
                    );
                    assert!(
                        Arc::ptr_eq(first_null_i, b.column(4 + i * 2)),
                        "AllNull Int64 columns in a page should share one Arc"
                    );
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(before_calls.load(Ordering::Relaxed), 3);
    assert_eq!(batches_seen.load(Ordering::Relaxed), 3);
    assert_eq!(total_seen, total_rows);

    let stopped_batches = AtomicUsize::new(0);
    let err = reader
        .scan_page_range_gated(
            0..reader.page_count(),
            &proj_refs,
            &opts,
            &mut || {
                if stopped_batches.load(Ordering::Relaxed) >= 1 {
                    return Err(VixError::Callback(anyhow::anyhow!("stop at page 1")));
                }
                Ok(())
            },
            &mut |_| {
                stopped_batches.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .unwrap_err();
    assert_eq!(stopped_batches.load(Ordering::Relaxed), 1);
    assert!(err.to_string().contains("stop at page 1"));
}

#[test]
fn v4_page_filter_prunes_source_reads_and_streams_broad_source_waves() {
    // 20 pages x 1,000 rows = 20,000 rows with ~1.5 KiB `_source` payloads so
    // both sparse pruning, broad `> 8,192`-row `SelectedStreaming`, and full-page
    // `WaveSourceBytes::Full` streaming are exercised across multi-page waves.
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("tag", DataType::Utf8, true),
        Field::new("bucket", DataType::Int64, true),
    ]));
    let total_rows = 20_000usize;
    let mut writer = VixV4Writer::new(
        &schema,
        VixV4WriteOptions {
            page_rows: 1_000,
            stripe_pages: 5,
            source_block_rows: 64,
            columns_complete: true,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut expected_sources: Vec<String> = Vec::with_capacity(total_rows);
    for base in (0..total_rows).step_by(1_000) {
        let mut ts = Vec::with_capacity(1_000);
        let mut tags = Vec::with_capacity(1_000);
        let mut buckets = Vec::with_capacity(1_000);
        let mut sources = Vec::with_capacity(1_000);
        for r in base..base + 1_000 {
            ts.push((total_rows - r) as i64);
            let tag = if matches!(r, 1_050 | 1_051 | 15_200 | 15_201 | 15_202) {
                "rare_needle"
            } else if r % 2 == 0 {
                "broad_even"
            } else {
                "ordinary"
            };
            tags.push(tag);
            buckets.push((r % 10) as i64);
            let pad: String = (0..1_200)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (b'a' + (state % 26) as u8) as char
                })
                .collect();
            let src = format!(r#"{{"r":{r},"tag":"{tag}","pad":"{pad}"}}"#);
            expected_sources.push(src.clone());
            sources.push(src);
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(tags)),
                Arc::new(Int64Array::from(buckets)),
            ],
        )
        .unwrap();
        writer
            .push_batch_with_source_array(batch, &StringArray::from(sources), None)
            .unwrap();
    }
    let data = Bytes::from(writer.finish().unwrap().output.to_bytes().unwrap());

    let collect_sources = |batch: &RecordBatch, utf8_as_view: bool, out: &mut Vec<(i64, String)>| {
        let ts_col = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        if utf8_as_view {
            let src_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                out.push((ts_col.value(i), src_col.value(i).to_string()));
            }
        } else {
            let src_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                out.push((ts_col.value(i), src_col.value(i).to_string()));
            }
        }
    };

    // Baseline: full unfiltered `_source` scan (exercises `WaveSourceBytes::Full` streaming)
    // under both 1-thread and 4-thread decode, and both `Utf8` and `Utf8View`.
    let mut baseline_bytes = 0usize;
    for (decode_threads, utf8_as_view) in [(1, false), (4, false), (4, true)] {
        let src = CountingRangeSource::new(data.clone());
        let reader = VixDocsV4::open_ranged(src.clone()).unwrap();
        let open_bytes = src.bytes();
        let opts = VixV4ScanOptions {
            decode_threads,
            utf8_as_view,
            ..Default::default()
        };
        let mut got = Vec::with_capacity(total_rows);
        reader
            .scan_page_range_with_filter(
                0..reader.page_count(),
                &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
                None,
                None,
                &[],
                &[],
                None,
                &opts,
                &mut |batch| {
                    collect_sources(&batch, utf8_as_view, &mut got);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(got.len(), total_rows);
        for (r, (ts, s)) in got.iter().enumerate() {
            assert_eq!(*ts, (total_rows - r) as i64);
            assert_eq!(s, &expected_sources[r]);
        }
        if baseline_bytes == 0 {
            baseline_bytes = src.bytes().saturating_sub(open_bytes);
        }
    }

    // Case A: Sparse `VixV4PageFilter` matching only 5 rows across 2 of 20 pages must
    // skip `_source` IO on the other 18 pages!
    {
        let src = CountingRangeSource::new(data.clone());
        let reader = VixDocsV4::open_ranged(src.clone()).unwrap();
        let open_bytes = src.bytes();
        let mut eval = |batch: &RecordBatch| -> crate::Result<VixV4PageFilterDecision> {
            let tag_col = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            Ok(VixV4PageFilterDecision::Keep(
                (0..batch.num_rows())
                .filter(|&i| tag_col.value(i) == "rare_needle")
                .map(|i| i as u32)
                .collect(),
            ))
        };
        let mut pf = VixV4PageFilter {
            columns: vec!["tag".to_string()],
            eval: &mut eval,
        };
        let opts = VixV4ScanOptions {
            decode_threads: 4,
            utf8_as_view: false,
            ..Default::default()
        };
        let mut got = Vec::new();
        reader
            .scan_page_range_with_filter(
                0..reader.page_count(),
                &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
                None,
                None,
                &[],
                &[],
                Some(&mut pf),
                &opts,
                &mut |batch| {
                    collect_sources(&batch, false, &mut got);
                    Ok(())
                },
            )
            .unwrap();
        let expected_rows = [1_050usize, 1_051, 15_200, 15_201, 15_202];
        assert_eq!(got.len(), expected_rows.len());
        for (idx, &r) in expected_rows.iter().enumerate() {
            assert_eq!(got[idx].0, (total_rows - r) as i64);
            assert_eq!(got[idx].1, expected_sources[r]);
        }
        let scan_bytes = src.bytes().saturating_sub(open_bytes);
        assert!(
            scan_bytes * 4 < baseline_bytes,
            "sparse VixV4PageFilter should skip >75% of `_source` IO: scan_bytes={scan_bytes} baseline={baseline_bytes}"
        );
    }

    // Case B: Broad `VixV4PageFilter` matching 10,000 rows (> 8,192 `SelectedStreaming`
    // threshold!) across all 20 pages under both 1-thread and 4-thread decode + both Utf8/Utf8View.
    for (decode_threads, utf8_as_view) in [(1, false), (4, false), (4, true)] {
        let src = CountingRangeSource::new(data.clone());
        let reader = VixDocsV4::open_ranged(src.clone()).unwrap();
        let mut eval = |batch: &RecordBatch| -> crate::Result<VixV4PageFilterDecision> {
            if utf8_as_view {
                let tag_col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                Ok(VixV4PageFilterDecision::Keep(
                    (0..batch.num_rows())
                    .filter(|&i| tag_col.value(i) == "broad_even")
                    .map(|i| i as u32)
                    .collect(),
                ))
            } else {
                let tag_col = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                Ok(VixV4PageFilterDecision::Keep(
                    (0..batch.num_rows())
                    .filter(|&i| tag_col.value(i) == "broad_even")
                    .map(|i| i as u32)
                    .collect(),
                ))
            }
        };
        let mut pf = VixV4PageFilter {
            columns: vec!["tag".to_string()],
            eval: &mut eval,
        };
        let opts = VixV4ScanOptions {
            decode_threads,
            utf8_as_view,
            ..Default::default()
        };
        let mut got = Vec::new();
        reader
            .scan_page_range_with_filter(
                0..reader.page_count(),
                &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
                None,
                None,
                &[],
                &[],
                Some(&mut pf),
                &opts,
                &mut |batch| {
                    collect_sources(&batch, utf8_as_view, &mut got);
                    Ok(())
                },
            )
            .unwrap();
        let expected_even: Vec<usize> = (0..total_rows)
            .filter(|&r| r % 2 == 0 && !matches!(r, 1_050 | 15_200 | 15_202))
            .collect();
        assert_eq!(got.len(), expected_even.len());
        for (idx, &r) in expected_even.iter().enumerate() {
            assert_eq!(got[idx].0, (total_rows - r) as i64);
            assert_eq!(got[idx].1, expected_sources[r]);
        }
    }

    // Case C: `VixV4PageFilter` refining a prior `row_selection` + `limit` early-stop.
    {
        let src = CountingRangeSource::new(data.clone());
        let reader = VixDocsV4::open_ranged(src.clone()).unwrap();
        let prior_sel: Vec<u64> = (0..total_rows as u64).step_by(5).collect();
        let mut eval = |batch: &RecordBatch| -> crate::Result<VixV4PageFilterDecision> {
            let b_col = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(VixV4PageFilterDecision::Keep(
                (0..batch.num_rows())
                .filter(|&i| b_col.value(i) == 0)
                .map(|i| i as u32)
                .collect(),
            ))
        };
        let mut pf = VixV4PageFilter {
            columns: vec!["bucket".to_string()],
            eval: &mut eval,
        };
        let opts = VixV4ScanOptions {
            decode_threads: 2,
            utf8_as_view: false,
            limit: Some(15),
            ..Default::default()
        };
        let mut got = Vec::new();
        reader
            .scan_page_range_with_filter(
                0..reader.page_count(),
                &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
                Some(&prior_sel),
                None,
                &[],
                &[],
                Some(&mut pf),
                &opts,
                &mut |batch| {
                    collect_sources(&batch, false, &mut got);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(got.len(), 15);
        for (idx, (ts, s)) in got.iter().enumerate() {
            let r = idx * 10;
            assert_eq!(*ts, (total_rows - r) as i64);
            assert_eq!(s, &expected_sources[r]);
        }
    }

    // Case D: Zero-hit `VixV4PageFilter` skips 100% of `_source` micro-blocks.
    {
        let src = CountingRangeSource::new(data.clone());
        let reader = VixDocsV4::open_ranged(src.clone()).unwrap();
        let open_bytes = src.bytes();
        let mut eval = |_batch: &RecordBatch| -> crate::Result<VixV4PageFilterDecision> {
            Ok(VixV4PageFilterDecision::Keep(Vec::new()))
        };
        let mut pf = VixV4PageFilter {
            columns: vec!["tag".to_string()],
            eval: &mut eval,
        };
        let mut got_batches = 0usize;
        reader
            .scan_page_range_with_filter(
                0..reader.page_count(),
                &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
                None,
                None,
                &[],
                &[],
                Some(&mut pf),
                &VixV4ScanOptions::default(),
                &mut |_| {
                    got_batches += 1;
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(got_batches, 0);
        let scan_bytes = src.bytes().saturating_sub(open_bytes);
        assert!(
            scan_bytes * 20 < baseline_bytes,
            "zero-hit VixV4PageFilter must not read `_source`: scan_bytes={scan_bytes} baseline={baseline_bytes}"
        );
    }

    // Case E: `VixV4PageFilterDecision::Disable` mid-scan fails open for the triggering page and
    // all subsequent pages/waves, and never invokes `eval` again on subsequent waves.
    {
        let src = CountingRangeSource::new(data.clone());
        let reader = VixDocsV4::open_ranged(src.clone()).unwrap();
        let calls = AtomicUsize::new(0);
        let mut eval = |batch: &RecordBatch| -> crate::Result<VixV4PageFilterDecision> {
            let n = calls.fetch_add(1, Ordering::Relaxed);
            if n == 1 {
                return Ok(VixV4PageFilterDecision::Disable);
            }
            Ok(VixV4PageFilterDecision::Keep(
                (0..batch.num_rows() as u32).collect(),
            ))
        };
        let mut pf = VixV4PageFilter {
            columns: vec!["tag".to_string()],
            eval: &mut eval,
        };
        let opts = VixV4ScanOptions {
            decode_threads: 2,
            max_wave_pages: 4,
            utf8_as_view: false,
            ..Default::default()
        };
        let mut got = Vec::with_capacity(total_rows);
        reader
            .scan_page_range_with_filter(
                0..reader.page_count(),
                &[TIMESTAMP_COL_NAME, SOURCE_COL_NAME],
                None,
                None,
                &[],
                &[],
                Some(&mut pf),
                &opts,
                &mut |batch| {
                    collect_sources(&batch, false, &mut got);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(got.len(), total_rows);
        for (r, (ts, s)) in got.iter().enumerate() {
            assert_eq!(*ts, (total_rows - r) as i64);
            assert_eq!(s, &expected_sources[r]);
        }
    }
}

#[test]
fn v4_demote_releases_shared_handle_page_meta_heap_bytes_and_lazy_field_lookup() {
    // 32 pages x 128 rows with string columns so `PageMeta.min/max` carry `StatScalar::Str`
    // heap allocations, plus 300 extra columns so materializing full Arrow `Schema` is obvious.
    let page_rows = 128usize;
    let n_pages = 32usize;
    let n_rows = page_rows * n_pages;
    let mut fields = vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("service", DataType::Utf8View, true),
        Field::new("pod", DataType::Utf8View, true),
    ];
    for i in 0..300usize {
        fields.push(Field::new(format!("extra_attr_{i:03}"), DataType::Utf8View, true));
    }
    let schema = Arc::new(Schema::new(fields));
    let ts: Vec<i64> = (0..n_rows).map(|i| 1_700_000_000_000 - i as i64).collect();
    let svcs: Vec<String> = (0..n_rows)
        .map(|i| format!("service-long-prefix-{:04}-xyz", i / page_rows))
        .collect();
    let pods: Vec<String> = (0..n_rows)
        .map(|i| format!("pod-deployment-replica-{:05}", i))
        .collect();
    let mut cols: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(ts)),
        Arc::new(StringViewArray::from(
            svcs.iter().map(|s| Some(s.as_str())).collect::<Vec<_>>(),
        )),
        Arc::new(StringViewArray::from(
            pods.iter().map(|s| Some(s.as_str())).collect::<Vec<_>>(),
        )),
    ];
    for _ in 0..300usize {
        cols.push(Arc::new(StringViewArray::from(vec![None::<&str>; n_rows])));
    }
    let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();
    let sources: Vec<String> = (0..n_rows)
        .map(|i| format!("{{\"service\":\"{}\"}}", svcs[i]))
        .collect();

    let mut dw = VixV4Writer::new(
        &schema,
        VixV4WriteOptions {
            page_rows,
            stripe_pages: 16,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    dw.push_batch(batch.clone(), sources.clone(), None).unwrap();
    let fin = dw.finish().unwrap();
    let data_bytes = Bytes::from(fin.output.to_bytes().unwrap());

    let mut idx_opts = crate::VixWriterOptions::default();
    idx_opts.docs_passthrough = true;
    idx_opts.vxi_v2 = true;
    let mut iw = crate::VixWriter::new(&schema, idx_opts, false);
    iw.push_batch_with_source_index_only(&batch, &StringArray::from(sources), None)
        .unwrap();
    iw.set_data_footer(fin.footer_payload);
    iw.set_data_object_bytes(data_bytes.len() as u64);
    let (idx_raw, _) = iw.finish_index_sidecar(n_rows as u64).unwrap();
    let idx_bytes = Bytes::from(idx_raw);

    let data_src = CountingRangeSource::new(data_bytes.clone());
    let idx_src = CountingRangeSource::new(idx_bytes);
    let mut rdr = crate::VixReader::open_ranged_with_index_sidecar_first(
        Arc::clone(&data_src) as Arc<dyn VixRangeSource>,
        Some(Arc::clone(&idx_src) as Arc<dyn VixRangeSource>),
        true,
    )
    .unwrap();

    // 1. Both `DocsPointReader::field_by_name` and `VixReader::docs_field_by_name` must resolve
    //    stored field types WITHOUT materializing the full Arrow Schema.
    let detached = rdr.detached_docs();
    let f1 = detached.field_by_name("service").unwrap().unwrap();
    assert_eq!(f1.data_type(), &DataType::Utf8View);
    assert!(detached.field_by_name("no_such_col").unwrap().is_none());
    let f2 = rdr.docs_field_by_name("pod").unwrap().unwrap();
    assert_eq!(f2.data_type(), &DataType::Utf8View);
    let shared = rdr
        .v4_docs_shared()
        .expect("lazy v4 handle opened during field lookup");
    assert!(
        !shared.is_schema_materialized(),
        "field_by_name must never eagerly materialize full v4 Arrow Schema"
    );

    // 2. Loading string column page tables must account for `StatScalar::Str` heap bytes
    //    inside `PageMeta.min/max`, strictly exceeding raw `n_pages * size_of::<PageMeta>()`.
    let bytes_before_pt = shared.retained_bytes();
    let _ = rdr.read_docs_columns_rows(&["service", "pod"], &[0, 500]).unwrap();
    let bytes_after_pt = shared.retained_bytes();
    let raw_struct_bytes = 2 * n_pages * std::mem::size_of::<PageMeta>();
    assert!(
        bytes_after_pt > bytes_before_pt + raw_struct_bytes + 1_024,
        "retained_bytes must account for PageMeta StatScalar::Str heap bytes + map overhead \
         (delta={} vs raw_struct_bytes={raw_struct_bytes})",
        bytes_after_pt.saturating_sub(bytes_before_pt)
    );

    // 3. `VixReader::demote()` must release its strong reference to `VixDocsV4Shared` so
    //    `V4_DOCS_CACHE` evictions actually free memory, while subsequent reads still work.
    assert_eq!(Arc::strong_count(&shared), 2);
    let _ = rdr.demote();
    assert!(
        rdr.v4_docs_shared().is_none(),
        "demote() must release V4DocsBacking::Ranged.opened"
    );
    assert_eq!(
        Arc::strong_count(&shared),
        1,
        "demoted VixReader must not pin VixDocsV4Shared after cache eviction"
    );
    let after_demote = rdr.read_docs_columns_rows(&["service"], &[10]).unwrap();
    assert_eq!(after_demote.num_rows(), 1);
}

#[test]
fn v4_streaming_page_encode_unaligned_batches_and_threads_byte_identical() {
    use arrow::array::{ArrayRef, BinaryArray};

    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("i64_for", DataType::Int64, true),
        Field::new("i64_sparse", DataType::Int64, true),
        Field::new("i64_all_null", DataType::Int64, true),
        Field::new("u64_col", DataType::UInt64, true),
        Field::new("f64_plain", DataType::Float64, true),
        Field::new("f64_zstd", DataType::Float64, true),
        Field::new("bool_col", DataType::Boolean, true),
        Field::new("utf8_dict", DataType::Utf8, true),
        Field::new("utf8_high", DataType::Utf8, true),
        Field::new("bin_col", DataType::Binary, true),
    ]));

    let total_rows = 2_317usize; // 4 full pages of 512 + 1 partial tail page of 269
    let page_rows = 512usize;
    let mut state = 0x1234_5678_9abc_def0u64;
    let mut next_u64 = || -> u64 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    let ts: Vec<i64> = (0..total_rows).map(|r| 1_700_000_000 - r as i64).collect();
    let i64_for: Vec<Option<i64>> = (0..total_rows)
        .map(|r| (r % 13 != 0).then_some(200 + (r % 7) as i64))
        .collect();
    let i64_sparse: Vec<Option<i64>> = (0..total_rows)
        .map(|r| (r % 100 == 7).then_some((r as i64) * 19))
        .collect();
    let i64_all_null: Vec<Option<i64>> = vec![None; total_rows];
    let u64_col: Vec<Option<u64>> = (0..total_rows)
        .map(|r| Some((i64::MAX as u64) + (r % 1024) as u64))
        .collect();
    let f64_plain: Vec<Option<f64>> = (0..total_rows)
        .map(|_| Some(f64::from_bits((next_u64() & 0x000f_ffff_ffff_ffff) | 0x3ff0_0000_0000_0000)))
        .collect();
    let f64_zstd: Vec<Option<f64>> = (0..total_rows)
        .map(|r| Some(((r % 16) as f64) * 0.5))
        .collect();
    let bool_col: Vec<Option<bool>> = (0..total_rows)
        .map(|r| (r % 11 != 0).then_some(r % 3 == 0))
        .collect();
    let utf8_dict: Vec<Option<String>> = (0..total_rows)
        .map(|r| (r % 19 != 0).then(|| format!("svc-{:02}", r % 12)))
        .collect();
    let utf8_high: Vec<Option<String>> = (0..total_rows)
        .map(|r| Some(format!("req-{r:05}-{:016x}", next_u64())))
        .collect();
    let bin_vals: Vec<Option<Vec<u8>>> = (0..total_rows)
        .map(|r| (r % 5 != 0).then(|| format!("bin-{r:04}").into_bytes()))
        .collect();
    let bin_arr = BinaryArray::from_iter(bin_vals.iter().map(|v| v.as_deref()));

    let full_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts.clone())) as ArrayRef,
            Arc::new(Int64Array::from(i64_for)),
            Arc::new(Int64Array::from(i64_sparse)),
            Arc::new(Int64Array::from(i64_all_null)),
            Arc::new(UInt64Array::from(u64_col)),
            Arc::new(Float64Array::from(f64_plain)),
            Arc::new(Float64Array::from(f64_zstd)),
            Arc::new(BooleanArray::from(bool_col)),
            Arc::new(StringArray::from(utf8_dict)),
            Arc::new(StringArray::from(utf8_high)),
            Arc::new(bin_arr),
        ],
    )
    .unwrap();
    let sources: Vec<String> = (0..total_rows)
        .map(|r| format!(r#"{{"row":{r},"svc":"svc-{:02}"}}"#, r % 12))
        .collect();
    let originals: Vec<String> = (0..total_rows)
        .map(|r| format!("orig-line-{r}"))
        .collect();

    // Verify reusable `PageEncodeScratch` matches fresh `encode_column_page` byte-for-byte.
    let mut scratch = super::codec::PageEncodeScratch::default();
    for (idx, field) in schema.fields().iter().enumerate() {
        let dtype = super::meta::ColDType::from_arrow(field.data_type()).unwrap();
        let page_slice = full_batch.column(idx).slice(0, page_rows);
        let fresh = super::codec::encode_column_page(&page_slice, dtype, 1).unwrap();
        let reused =
            super::codec::encode_column_page_with_scratch(&page_slice, dtype, 1, &mut scratch)
                .unwrap();
        assert_eq!(fresh.codec, reused.codec);
        assert_eq!(fresh.bytes, reused.bytes);
        assert_eq!(fresh.raw_len, reused.raw_len);
        assert_eq!(fresh.non_null_count, reused.non_null_count);
        assert_eq!(fresh.min, reused.min);
        assert_eq!(fresh.max, reused.max);
    }

    // A: Single monolithic batch, 1 encode thread.
    let opts_1t = VixV4WriteOptions {
        page_rows,
        stripe_pages: 2,
        source_block_rows: 64,
        encode_threads: 1,
        ..Default::default()
    };
    let mut w_mono = VixV4Writer::new(&schema, opts_1t, true).unwrap();
    w_mono
        .push_batch(full_batch.clone(), sources.clone(), Some(originals.clone()))
        .unwrap();
    let fin_mono = w_mono.finish().unwrap();
    assert_eq!(fin_mono.stripe_count, 3);
    let bytes_mono = fin_mono.output.to_bytes().unwrap();

    // B: Odd unaligned slices via `push_batch_with_source_array`, 4 encode threads.
    let opts_4t = VixV4WriteOptions {
        page_rows,
        stripe_pages: 2,
        source_block_rows: 64,
        encode_threads: 4,
        ..Default::default()
    };
    let mut w_unaligned = VixV4Writer::new(&schema, opts_4t.clone(), true).unwrap();
    let chunk_sizes = [1usize, 137, 512, 300, 777, 17, 573];
    assert_eq!(chunk_sizes.iter().sum::<usize>(), total_rows);
    let mut pos = 0usize;
    for &sz in &chunk_sizes {
        let sub = full_batch.slice(pos, sz);
        let sub_src = StringArray::from(sources[pos..pos + sz].to_vec());
        let sub_orig = StringArray::from(originals[pos..pos + sz].to_vec());
        w_unaligned
            .push_batch_with_source_array(sub, &sub_src, Some(&sub_orig))
            .unwrap();
        assert!(
            w_unaligned.staged_unencoded_rows() < page_rows,
            "unencoded buffer must never retain >= 1 full page"
        );
        pos += sz;
    }
    let bytes_unaligned = w_unaligned.finish().unwrap().output.to_bytes().unwrap();
    assert_eq!(
        bytes_mono, bytes_unaligned,
        "unaligned 4-thread streaming v4 write must be byte-identical to monolithic 1-thread write"
    );

    // C: Page-aligned slices via `push_batch`, 4 encode threads.
    let mut w_aligned = VixV4Writer::new(&schema, opts_4t, true).unwrap();
    let mut off = 0usize;
    while off < total_rows {
        let take = page_rows.min(total_rows - off);
        w_aligned
            .push_batch(
                full_batch.slice(off, take),
                sources[off..off + take].to_vec(),
                Some(originals[off..off + take].to_vec()),
            )
            .unwrap();
        if take == page_rows {
            assert_eq!(
                w_aligned.staged_unencoded_rows(),
                0,
                "aligned full-page push must encode and drop raw batch immediately"
            );
        }
        off += take;
    }
    let bytes_aligned = w_aligned.finish().unwrap().output.to_bytes().unwrap();
    assert_eq!(
        bytes_mono, bytes_aligned,
        "aligned 4-thread streaming v4 write must be byte-identical"
    );

    // Verify full readback including `_timestamp`, `_source`, `_original`, and analytical columns.
    let reader = VixDocsV4::open(Bytes::from(bytes_unaligned)).unwrap();
    assert_eq!(reader.row_count(), total_rows as u64);
    assert_eq!(reader.page_count(), 5);
    let orig_rows: usize = (0..reader.meta().stripes.len())
        .flat_map(|sid| reader.stripe_original_blocks(sid).unwrap())
        .map(|b| usize::from(b.row_count))
        .sum();
    assert_eq!(orig_rows, total_rows);
    let mut got_rows = 0usize;
    reader
        .scan_page_range_with_filter(
            0..reader.page_count(),
            &[
                TIMESTAMP_COL_NAME,
                "i64_sparse",
                "utf8_high",
                SOURCE_COL_NAME,
            ],
            None,
            None,
            &[],
            &[],
            None,
            &VixV4ScanOptions {
                utf8_as_view: false,
                ..Default::default()
            },
            &mut |batch| {
                let ts_a = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let sp_a = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                let src_a = batch.column(3).as_any().downcast_ref::<StringArray>().unwrap();
                for i in 0..batch.num_rows() {
                    let r = got_rows + i;
                    assert_eq!(ts_a.value(i), ts[r]);
                    if r % 100 == 7 {
                        assert!(!sp_a.is_null(i));
                        assert_eq!(sp_a.value(i), (r as i64) * 19);
                    } else {
                        assert!(sp_a.is_null(i));
                    }
                    assert_eq!(src_a.value(i), sources[r]);
                }
                got_rows += batch.num_rows();
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(got_rows, total_rows);
}

#[test]
fn v4_streaming_wide_sparse_interleaved_keeps_memory_bounded_and_single_stripe() {
    use arrow::{
        array::ArrayRef,
        buffer::{BooleanBuffer, MutableBuffer, NullBuffer, ScalarBuffer},
    };

    // 100 interleaved schemas x 10 Int64 cols = 1,000 analytical cols, 16 pages x 1,024 rows.
    // Expanded dense value slots across 16 pages would be 128 MiB; streaming page-by-page
    // encoding immediately compresses each 1%-density page with `PageCodec::Sparse`.
    const N_GROUPS: usize = 100;
    const COLS_PER_GROUP: usize = 10;
    const N_COLS: usize = N_GROUPS * COLS_PER_GROUP;
    const PAGE_ROWS: usize = 1_024;
    const PAGES: usize = 16;

    let mut fields = Vec::with_capacity(N_COLS + 1);
    fields.push(Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false));
    for c in 0..N_COLS {
        fields.push(Field::new(format!("c{c:04}"), DataType::Int64, true));
    }
    let schema = Arc::new(Schema::new(fields));
    let mut writer = VixV4Writer::new(
        &schema,
        VixV4WriteOptions {
            page_rows: PAGE_ROWS,
            stripe_pages: PAGES,
            encode_threads: 4,
            ..Default::default()
        },
        false,
    )
    .unwrap();

    let mut max_encoded_bytes = 0usize;
    for p in 0..PAGES {
        let base = p * PAGE_ROWS;
        let ts: Vec<i64> = (0..PAGE_ROWS)
            .map(|r| 2_000_000_000 - (base + r) as i64)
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
                vals[r] = ((base + r) as i64) * 17 + c as i64;
                arrow::util::bit_util::set_bit(vslice, r);
                r += N_GROUPS;
            }
            let nulls = NullBuffer::new(BooleanBuffer::new(validity.into(), 0, PAGE_ROWS));
            cols.push(Arc::new(Int64Array::new(
                ScalarBuffer::from(vals),
                Some(nulls),
            )));
        }
        let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();
        let src = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!(r#"{{"r":{}}}"#, base + r)));
        writer
            .push_batch_with_source_array(batch, &src, None)
            .unwrap();
        assert_eq!(
            writer.staged_unencoded_rows(),
            0,
            "page {p}: aligned slice must not accumulate unencoded Arrow batches"
        );
        max_encoded_bytes = max_encoded_bytes.max(writer.stripe_encoded_bytes());
    }

    let expanded_raw_bytes = PAGES * PAGE_ROWS * N_COLS * std::mem::size_of::<i64>();
    assert!(
        max_encoded_bytes * 10 < expanded_raw_bytes,
        "sparse wide stripe encoded buffer ({max_encoded_bytes} B) should be >10x smaller than raw wide stripe ({expanded_raw_bytes} B)"
    );

    let fin = writer.finish().unwrap();
    assert_eq!(fin.stripe_count, 1, "sparse wide table must preserve single 16-page stripe");
    assert_eq!(fin.row_count, (PAGES * PAGE_ROWS) as u64);

    let reader = VixDocsV4::open(Bytes::from(fin.output.to_bytes().unwrap())).unwrap();
    // Spot-check columns from first, middle, and last schema groups across all pages.
    let mut rows_checked = 0usize;
    reader
        .scan_page_range_with_filter(
            0..reader.page_count(),
            &["c0000", "c0505", "c0999"],
            None,
            None,
            &[],
            &[],
            None,
            &VixV4ScanOptions::default(),
            &mut |batch| {
                let c0 = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let c505 = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                let c999 = batch.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..batch.num_rows() {
                    let global_r = rows_checked + i;
                    let local_r = global_r % PAGE_ROWS;
                    for (arr, col_id) in [(c0, 0usize), (c505, 505usize), (c999, 999usize)] {
                        let g = col_id / COLS_PER_GROUP;
                        if local_r % N_GROUPS == g {
                            assert!(!arr.is_null(i));
                            assert_eq!(arr.value(i), (global_r as i64) * 17 + col_id as i64);
                        } else {
                            assert!(arr.is_null(i));
                        }
                    }
                }
                rows_checked += batch.num_rows();
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(rows_checked, PAGES * PAGE_ROWS);
}

#[test]
fn v4_stripe_max_encoded_bytes_splits_dense_wide_table_on_page_boundaries() {
    use arrow::array::ArrayRef;

    const N_COLS: usize = 64;
    const PAGE_ROWS: usize = 512;
    const PAGES: usize = 8; // 8 x 256 KiB = 2 MiB of incompressible Float64 pages

    let mut fields = Vec::with_capacity(N_COLS + 1);
    fields.push(Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false));
    for c in 0..N_COLS {
        fields.push(Field::new(format!("f{c:02}"), DataType::Float64, false));
    }
    let schema = Arc::new(Schema::new(fields));
    let mut writer = VixV4Writer::new(
        &schema,
        VixV4WriteOptions {
            page_rows: PAGE_ROWS,
            stripe_pages: 64,
            // ~256 KiB/page encoded -> flush every 2 pages cleanly on page boundaries.
            stripe_max_encoded_bytes: 512 * 1024,
            encode_threads: 4,
            ..Default::default()
        },
        false,
    )
    .unwrap();

    let mut state = 0xfeed_face_cafe_babeu64;
    let mut expected_f0 = Vec::with_capacity(PAGES * PAGE_ROWS);
    let mut expected_flast = Vec::with_capacity(PAGES * PAGE_ROWS);
    for p in 0..PAGES {
        let base = p * PAGE_ROWS;
        let ts: Vec<i64> = (0..PAGE_ROWS).map(|r| 1_000_000 - (base + r) as i64).collect();
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(N_COLS + 1);
        cols.push(Arc::new(Int64Array::from(ts)));
        for c in 0..N_COLS {
            let mut vals = Vec::with_capacity(PAGE_ROWS);
            for _ in 0..PAGE_ROWS {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let v = f64::from_bits((state & 0x000f_ffff_ffff_ffff) | 0x3ff0_0000_0000_0000);
                vals.push(v);
                if c == 0 {
                    expected_f0.push(v);
                } else if c == N_COLS - 1 {
                    expected_flast.push(v);
                }
            }
            cols.push(Arc::new(Float64Array::from(vals)));
        }
        let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();
        let src = StringArray::from_iter_values((0..PAGE_ROWS).map(|r| format!(r#"{{"r":{}}}"#, base + r)));
        writer
            .push_batch_with_source_array(batch, &src, None)
            .unwrap();
    }

    let fin = writer.finish().unwrap();
    assert_eq!(fin.row_count, (PAGES * PAGE_ROWS) as u64);
    assert_eq!(fin.stripe_count, 4, "512 KiB encoded cap should split 8 dense 256 KiB pages into 4 stripes");

    let reader = VixDocsV4::open(Bytes::from(fin.output.to_bytes().unwrap())).unwrap();
    for s in &reader.meta().stripes {
        assert_eq!(s.page_count, 2);
        assert_eq!(s.row_count, (2 * PAGE_ROWS) as u64);
    }
    let mut checked = 0usize;
    reader
        .scan_page_range_with_filter(
            0..reader.page_count(),
            &["f00", "f63"],
            None,
            None,
            &[],
            &[],
            None,
            &VixV4ScanOptions::default(),
            &mut |batch| {
                let a0 = batch.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
                let al = batch.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
                for i in 0..batch.num_rows() {
                    assert_eq!(a0.value(i).to_bits(), expected_f0[checked + i].to_bits());
                    assert_eq!(al.value(i).to_bits(), expected_flast[checked + i].to_bits());
                }
                checked += batch.num_rows();
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(checked, PAGES * PAGE_ROWS);
}

#[test]
fn v4_writer_drop_without_finish_shuts_down_worker_pool_cleanly() {
    use arrow::array::ArrayRef;

    let mut fields = vec![Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false)];
    for c in 0..16 {
        fields.push(Field::new(format!("c{c:02}"), DataType::Int64, true));
    }
    let schema = Arc::new(Schema::new(fields));
    let page_rows = 256usize;

    for _ in 0..4 {
        let mut writer = VixV4Writer::new(
            &schema,
            VixV4WriteOptions {
                page_rows,
                stripe_pages: 8,
                encode_threads: 4,
                ..Default::default()
            },
            false,
        )
        .unwrap();
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(17);
        for c in 0..17 {
            cols.push(Arc::new(Int64Array::from_iter_values(
                (0..page_rows).map(|r| (r + c) as i64),
            )));
        }
        let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();
        let src = StringArray::from_iter_values((0..page_rows).map(|r| format!(r#"{{"r":{r}}}"#)));
        writer
            .push_batch_with_source_array(batch.clone(), &src, None)
            .unwrap();
        writer
            .push_batch_with_source_array(batch, &src, None)
            .unwrap();
        drop(writer);
    }
}

#[test]
fn v4_page_encode_scratch_grows_buffer_across_increasing_incompressible_pages() {
    use arrow::array::{ArrayRef, BinaryArray};

    // Reproduces the `Vec::reserve` after `clear()` trap: when a worker compresses an
    // incompressible page of size `S` and then one of size `~1.5 * S` (`old_cap < bound < 2 * old_cap`),
    // the reused scratch buffer must grow to at least `compress_bound(new_len)`.
    let mut state = 0xa5a5_5a5a_1357_9bdfu64;
    let mut make_incompressible_bin_page = |bytes_per_row: usize| -> ArrayRef {
        let rows = 512usize;
        let mut vals: Vec<Vec<u8>> = Vec::with_capacity(rows);
        for _ in 0..rows {
            let mut buf = Vec::with_capacity(bytes_per_row);
            for _ in 0..bytes_per_row {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                buf.push((state & 0xff) as u8);
            }
            vals.push(buf);
        }
        let arr = BinaryArray::from_iter_values(vals.iter().map(Vec::as_slice));
        Arc::new(arr) as ArrayRef
    };

    let mut scratch = super::codec::PageEncodeScratch::default();
    for bytes_per_row in [128usize, 192, 280, 410] {
        let arr = make_incompressible_bin_page(bytes_per_row);
        let reused = super::codec::encode_column_page_with_scratch(
            &arr,
            super::meta::ColDType::Binary,
            1,
            &mut scratch,
        )
        .unwrap();
        let fresh =
            super::codec::encode_column_page(&arr, super::meta::ColDType::Binary, 1).unwrap();
        assert_eq!(reused.bytes, fresh.bytes);
        assert_eq!(reused.codec, fresh.codec);
        assert_eq!(reused.raw_len, fresh.raw_len);
    }
}

#[test]
fn v4_concurrent_page_table_preload_coalesces_v1_and_v2() {
    let n = 16_384usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new(TIMESTAMP_COL_NAME, DataType::Int64, false),
        Field::new("svc", DataType::Utf8, true),
        Field::new("status", DataType::Utf8, true),
        Field::new("dur", DataType::Int64, true),
    ]));
    let ts: Vec<i64> = (0..n).map(|i| 1_796_500_000_000_000 - i as i64).collect();
    let svc: Vec<String> = (0..n).map(|i| format!("svc-{}", i % 16)).collect();
    let status: Vec<String> = (0..n)
        .map(|i| if i % 5 == 0 { "ERROR" } else { "OK" }.to_string())
        .collect();
    let dur: Vec<i64> = (0..n).map(|i| (i * 31 % 10_000) as i64).collect();
    let src: Vec<String> = (0..n).map(|i| format!("{{\"id\":{i}}}")).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts)),
            Arc::new(StringArray::from(svc)),
            Arc::new(StringArray::from(status)),
            Arc::new(Int64Array::from(dur)),
        ],
    )
    .unwrap();

    for meta_version in [META_VERSION_V1, META_VERSION_V2] {
        let mut w = VixV4Writer::new(
            &schema,
            VixV4WriteOptions {
                page_rows: 1024,
                meta_version,
                ..Default::default()
            },
            false,
        )
        .unwrap();
        w.push_batch(batch.clone(), src.clone(), None).unwrap();
        let data = Bytes::from(w.finish().unwrap().output.to_bytes().unwrap());

        // Open once, detach `shared` (empty `tail_bytes` on rebound handles so v2 MUST fetch
        // `page_tables_v4` from the range source).
        let open_src = CountingRangeSource::new(data.clone());
        let opener =
            VixDocsV4::open_ranged(Arc::clone(&open_src) as Arc<dyn VixRangeSource>).unwrap();
        assert_eq!(opener.meta().meta_version, meta_version);
        let shared = opener.shared();

        // Race 8 concurrent threads calling `preload_columns_by_name` on the cold `shared`.
        let rebound_src = CountingRangeSource::new(data);
        let barrier = Arc::new(std::sync::Barrier::new(8));
        std::thread::scope(|s| {
            let mut handles = Vec::new();
            for _ in 0..8 {
                let sh = Arc::clone(&shared);
                let src_c = Arc::clone(&rebound_src);
                let bar = Arc::clone(&barrier);
                handles.push(s.spawn(move || {
                    let r = VixDocsV4::from_shared(sh, src_c as Arc<dyn VixRangeSource>);
                    bar.wait();
                    r.preload_columns_by_name(&["svc", "status", "dur", "missing_col"])
                        .unwrap();
                    assert_eq!(r.page_count(), 16);
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        });
        let fetches = rebound_src.fetches();
        if meta_version == META_VERSION_V2 {
            assert_eq!(
                fetches, 1,
                "8 concurrent MetaV4 v2 slices must coalesce into exactly 1 page_tables_v4 fetch (got {fetches})"
            );
        } else {
            assert_eq!(
                fetches, 0,
                "MetaV4 v1 page tables are inline and must incur 0 extra fetches (got {fetches})"
            );
        }
    }
}
