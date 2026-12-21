// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};

use super::*;
use crate::{
    container::{FieldEntry, FieldTypeFlags},
    source::VixRangeSource,
};

struct CountingSource {
    data: Bytes,
    fetches: AtomicUsize,
    bytes: AtomicUsize,
}

impl CountingSource {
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
    #[allow(dead_code)]
    fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
    fn reset(&self) {
        self.fetches.store(0, Ordering::Relaxed);
        self.bytes.store(0, Ordering::Relaxed);
    }
}

impl VixRangeSource for CountingSource {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }
    fn fetch(&self, range: std::ops::Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        self.bytes
            .fetch_add((range.end - range.start) as usize, Ordering::Relaxed);
        futures::future::ready(Ok(
            self.data.slice(range.start as usize..range.end as usize)
        ))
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

fn ckey(fid: u16, token: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(2 + token.len());
    v.extend_from_slice(&fid.to_be_bytes());
    v.extend_from_slice(token);
    v
}

#[test]
fn vxi_v2_postings_all_4_codecs_roundtrip_skip_gallop_and_limit() {
    let row_count = 100_000u32;

    // 1. DenseAll
    let all: Vec<u32> = (0..row_count).collect();
    let enc_all = encode_posting_v2(&all, row_count).unwrap();
    assert_eq!(enc_all, vec![POSTING_CODEC_DENSE_ALL]);
    assert_eq!(decode_posting_v2_all(&enc_all, row_count).unwrap(), all);

    // 2. ComplementBitPack4xSkip (92% density -> complement is only 8,000 docs!)
    let high_freq: Vec<u32> = (0..row_count).filter(|x| x % 13 != 0).collect();
    let enc_hf = encode_posting_v2(&high_freq, row_count).unwrap();
    assert_eq!(
        enc_hf[0], POSTING_CODEC_COMPLEMENT_BITPACK_SKIP,
        "92% list should pick ComplementBitPack4xSkip"
    );
    assert_eq!(
        decode_posting_v2_all(&enc_hf, row_count).unwrap(),
        high_freq
    );

    // 3. BitPack4xSkip (5% density = 5,000 docs -> skip table active!)
    let sparse: Vec<u32> = (0..row_count).filter(|x| x % 20 == 7).collect();
    let enc_sp = encode_posting_v2(&sparse, row_count).unwrap();
    assert_eq!(enc_sp[0], POSTING_CODEC_BITPACK_SKIP);
    assert_eq!(decode_posting_v2_all(&enc_sp, row_count).unwrap(), sparse);

    // 4. Medium pseudo-random ~33% density (non-constant deltas) -> ChunkedBitset
    let med: Vec<u32> = (0..row_count)
        .filter(|x| (x.wrapping_mul(2_654_435_761) >> 24) % 3 == 0)
        .collect();
    let enc_med = encode_posting_v2(&med, row_count).unwrap();
    assert_eq!(enc_med[0], POSTING_CODEC_CHUNKED_BITSET);
    assert_eq!(decode_posting_v2_all(&enc_med, row_count).unwrap(), med);

    // 5. Exact intersection across every codec combination!
    let rare = vec![7u32, 27, 47, 13007, 55007, 99987];
    let got_hf = intersect_posting_v2_with_sorted(&rare, &enc_hf, row_count).unwrap();
    let exp_hf: Vec<u32> = rare.iter().copied().filter(|x| x % 13 != 0).collect();
    assert_eq!(got_hf, exp_hf);

    let got_med = intersect_posting_v2_with_sorted(&rare, &enc_med, row_count).unwrap();
    let exp_med: Vec<u32> = rare
        .iter()
        .copied()
        .filter(|x| (x.wrapping_mul(2_654_435_761) >> 24) % 3 == 0)
        .collect();
    assert_eq!(got_med, exp_med);

    // 6. Streaming cursor galloping AND with LIMIT 10!
    let mut ca = PostingV2Cursor::from_plist(&enc_hf, row_count).unwrap();
    let mut cb = PostingV2Cursor::from_plist(&enc_sp, row_count).unwrap();
    let top10 = intersect_two_postings_v2(&mut ca, &mut cb, Some(10)).unwrap();
    let exp10: Vec<u32> = (0..row_count)
        .filter(|x| x % 13 != 0 && x % 20 == 7)
        .take(10)
        .collect();
    assert_eq!(top10, exp10);

    let mut cm = PostingV2Cursor::from_plist(&enc_med, row_count).unwrap();
    let mut cs = PostingV2Cursor::from_plist(&enc_sp, row_count).unwrap();
    let top15 = intersect_two_postings_v2(&mut cm, &mut cs, Some(15)).unwrap();
    let exp15: Vec<u32> = (0..row_count)
        .filter(|x| (x.wrapping_mul(2_654_435_761) >> 24) % 3 == 0 && x % 20 == 7)
        .take(15)
        .collect();
    assert_eq!(top15, exp15);
}

#[test]
fn vxi_v2_end_to_end_1rtt_open_in_slot_point_ranged_skip_and_bail() {
    let row_count = 60_000u32;
    let mut w = VxiV2Writer::new(row_count, VxiV2WriteOptions::default()).unwrap();
    w.set_fields(&[
        FieldEntry {
            name: "ns".to_string(),
            types: FieldTypeFlags::TERM,
        },
        FieldEntry {
            name: "pod".to_string(),
            types: FieldTypeFlags::TERM,
        },
        FieldEntry {
            name: "trace_id".to_string(),
            types: FieldTypeFlags::TERM,
        },
    ])
    .unwrap();

    // Sorted composite keys by (fid, token):
    // fid 0 ("ns"): "kube-system" (92% -> ComplementBitPack4xSkip), "obs" (8% -> BitPack4xSkip)
    let kube_docs: Vec<u32> = (0..row_count).filter(|x| x % 13 != 0).collect();
    let obs_docs: Vec<u32> = (0..row_count).filter(|x| x % 13 == 0).collect();
    w.push_term(&ckey(0, b"kube-system"), &kube_docs).unwrap();
    w.push_term(&ckey(0, b"obs"), &obs_docs).unwrap();

    // fid 1 ("pod"): "pod-inline" (5 docs -> inline pool), "pod-pair" (2 docs -> 8B pair slot),
    // "pod-rare" (50 docs -> BitPack4xSkip)
    let pod_inline = vec![10u32, 200, 3000, 40000, 59999];
    let pod_pair = vec![13u32, 50000];
    let pod_rare: Vec<u32> = (0..50).map(|i| i * 1199 + 5).collect();
    w.push_term(&ckey(1, b"pod-inline"), &pod_inline).unwrap();
    w.push_term(&ckey(1, b"pod-pair"), &pod_pair).unwrap();
    w.push_term(&ckey(1, b"pod-rare"), &pod_rare).unwrap();

    // fid 2 ("trace_id"): 5,000 unique single-doc traces (8B in-slot Single!)
    for i in 0..5_000u32 {
        let tid = format!("tid-{i:06}-abc");
        w.push_term(&ckey(2, tid.as_bytes()), &[i * 11]).unwrap();
    }

    let fin = w.finish().unwrap();
    let bytes = Bytes::from(fin.sidecar_bytes);
    let src = CountingSource::new(bytes.clone());

    // 1. Verify 1-RTT fat-tail open!
    let rdr = VxiV2Reader::open_ranged(Arc::clone(&src) as Arc<dyn VixRangeSource>).unwrap();
    assert_eq!(src.fetches(), 1, "vxi_v2 open_ranged must finish in 1 RTT!");
    assert_eq!(rdr.row_count(), row_count);
    assert_eq!(rdr.term_count(), 5_005);

    // 2. Single-doc point lookup (`trace_id`): zero plist reads!
    src.reset();
    let ord = rdr.lookup_exact("trace_id", b"tid-002345-abc").unwrap().unwrap();
    let docs = rdr.read_postings_for_ordinal(ord).unwrap();
    assert_eq!(docs, vec![2345 * 11]);
    assert!(
        src.fetches() <= 2,
        "at most 1 dict block + 1 slot block (0 plist reads; 0 if covered by fat-tail!)"
    );

    // 3. Pair & Inline point lookups
    let ord_pair = rdr.lookup_exact("pod", b"pod-pair").unwrap().unwrap();
    assert_eq!(rdr.read_postings_for_ordinal(ord_pair).unwrap(), pod_pair);
    let ord_in = rdr.lookup_exact("pod", b"pod-inline").unwrap().unwrap();
    assert_eq!(rdr.read_postings_for_ordinal(ord_in).unwrap(), pod_inline);

    // 4. High-freq (92% complement) AND rare (50 docs) intersection!
    let and_res = rdr
        .intersect_exact_terms(&[("ns", b"kube-system"), ("pod", b"pod-rare")], None)
        .unwrap();
    let exp_and: Vec<u32> = pod_rare.iter().copied().filter(|x| x % 13 != 0).collect();
    assert_eq!(and_res, exp_and);

    // 5. Parallel dict walk + 0-plist bail-out on dense match vs exact match on rare match!
    rdr.clear_caches();
    src.reset();
    let bailed = rdr
        .eval_contains_with_bail("ns", b"kube", false, 0.25, 4)
        .unwrap();
    assert!(
        matches!(bailed, ContainsEvalOutcome::BailedToDataScan { matched_terms: 1, .. }),
        "92% match must bail with 0 plist reads!"
    );

    let exact_contains = rdr
        .eval_contains_with_bail("trace_id", b"-00234", false, 0.25, 4)
        .unwrap();
    match exact_contains {
        ContainsEvalOutcome::Matched(ids) => {
            let exp: Vec<u32> = (2340..2350).map(|i| i * 11).collect();
            assert_eq!(ids, exp);
        }
        other => panic!("expected Matched for rare substring, got {other:?}"),
    }
}

fn build_test_docs_batch(
    start_row: usize,
    n_rows: usize,
) -> (
    Arc<arrow::datatypes::Schema>,
    arrow::array::Int64Array,
    Vec<(String, arrow::array::ArrayRef)>,
    arrow::array::StringArray,
) {
    use arrow::{
        array::{ArrayRef, Int64Array, StringArray, StringBuilder},
        datatypes::{DataType, Field, Schema},
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("service", DataType::Utf8, true),
        Field::new("env", DataType::Utf8, true),
        Field::new("level", DataType::Utf8, true),
        Field::new("always", DataType::Utf8, true),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("pair_id", DataType::Utf8, true),
        Field::new("small_id", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
        Field::new("latency", DataType::Int64, true),
        Field::new("nullable", DataType::Utf8, true),
    ]));
    let mut ts = Vec::with_capacity(n_rows);
    let mut service = StringBuilder::new();
    let mut env = StringBuilder::new();
    let mut level = StringBuilder::new();
    let mut always = StringBuilder::new();
    let mut trace_id = StringBuilder::new();
    let mut pair_id = StringBuilder::new();
    let mut small_id = StringBuilder::new();
    let mut body = StringBuilder::new();
    let mut latency = Vec::with_capacity(n_rows);
    let mut nullable = StringBuilder::new();
    let mut sources = Vec::with_capacity(n_rows);

    let services = ["api", "auth", "billing", "gateway", "search"];
    for i in 0..n_rows {
        let g = start_row + i;
        ts.push(1_700_000_000_000_000i64 - (g as i64) * 100);
        let svc = services[g % services.len()];
        let ev = if g % 25 == 0 { "staging" } else { "prod" };
        let lv = if g % 5 < 2 { "INFO" } else { "DEBUG" };
        let tid = format!("tid-{g:06}-xyz");
        let pid = format!("pid-{:05}", g / 2);
        let sid = format!("sid-{:05}", g / 7);
        let b = if g % 17 == 0 {
            format!("HTTP/1.1 502 upstream timeout service={svc} req={g}")
        } else {
            format!("GET /v1/healthz 200 ok service={svc}")
        };
        let lat = (g % 50) as i64 * 10;
        service.append_value(svc);
        env.append_value(ev);
        level.append_value(lv);
        always.append_value("constant-all");
        trace_id.append_value(&tid);
        pair_id.append_value(&pid);
        small_id.append_value(&sid);
        body.append_value(&b);
        latency.push(lat);
        let nullable_json = if g % 4 == 0 {
            nullable.append_null();
            String::new()
        } else if g % 4 == 1 {
            nullable.append_value("");
            r#","nullable":"""#.to_string()
        } else {
            let v = format!("val-中文-{}", g % 11);
            nullable.append_value(&v);
            format!(r#","nullable":"{v}""#)
        };
        sources.push(format!(
            r#"{{"service":"{svc}","env":"{ev}","level":"{lv}","always":"constant-all","trace_id":"{tid}","pair_id":"{pid}","small_id":"{sid}","body":"{b}","latency":{lat}{nullable_json}}}"#
        ));
    }

    let cs_cols: Vec<(String, ArrayRef)> = vec![
        ("service".into(), Arc::new(service.finish())),
        ("env".into(), Arc::new(env.finish())),
        ("level".into(), Arc::new(level.finish())),
        ("always".into(), Arc::new(always.finish())),
        ("trace_id".into(), Arc::new(trace_id.finish())),
        ("pair_id".into(), Arc::new(pair_id.finish())),
        ("small_id".into(), Arc::new(small_id.finish())),
        ("body".into(), Arc::new(body.finish())),
        ("latency".into(), Arc::new(Int64Array::from(latency))),
        ("nullable".into(), Arc::new(nullable.finish())),
    ];
    (schema, Int64Array::from(ts), cs_cols, StringArray::from(sources))
}

#[test]
fn vxi_v2_full_vix_reader_query_parity_vs_v1_mem_and_ranged() {
    use crate::{
        FileBloomProbe, VixQuery, VixReader, VixWriter, VixWriterOptions,
        numeric::{canonical_i64_text, numeric_value_token},
    };
    let (schema, ts, cs_cols, src) = build_test_docs_batch(0, 6_000);

    let build_pair = |vxi_v2: bool| -> (Bytes, Bytes) {
        let opts = VixWriterOptions {
            fts_field_names: vec!["body".into()],
            bloom_field_names: vec!["trace_id".into(), "service".into()],
            bloom_composite: true,
            postings_plist_min_docs: 32,
            sidecar_tail_zstd: true,
            sidecar_meta_fb: true,
            sidecar_meta_only: true,
            columns_complete: true,
            vxi_v2,
            ..Default::default()
        };
        let mut w = VixWriter::new(&schema, opts, false);
        w.push_docs_rows(&ts, &cs_cols, &src, None).unwrap();
        let (data, index) = w.finish().unwrap();
        (
            Bytes::from(data),
            Bytes::from(index.expect("indexed sidecar")),
        )
    };

    let (d1, i1) = build_pair(false);
    let (d2, i2) = build_pair(true);
    assert!(
        i2.len() < i1.len(),
        "expected vxi_v2 ({}) < vxi_v1 ({})",
        i2.len(),
        i1.len()
    );

    let r1_mem = VixReader::open_with_index(d1.clone(), Some(i1.clone())).unwrap();
    let r2_mem = VixReader::open_with_index(d2.clone(), Some(i2.clone())).unwrap();
    assert_eq!(r1_mem.layout_gen(), 2);
    assert_eq!(r2_mem.layout_gen(), 3);

    let s2_data = CountingSource::new(d2.clone());
    let s2_idx = CountingSource::new(i2.clone());
    let r2_ranged = VixReader::open_ranged_with_index_sidecar_first(
        Arc::clone(&s2_data) as Arc<dyn VixRangeSource>,
        Some(Arc::clone(&s2_idx) as Arc<dyn VixRangeSource>),
        true,
    )
    .unwrap();
    assert_eq!(s2_data.fetches(), 0, "sidecar-first open must not touch data file");
    assert_eq!(r2_ranged.layout_gen(), 3);
    assert_eq!(r2_ranged.term_count(), r1_mem.term_count());
    assert_eq!(r2_ranged.row_count(), r1_mem.row_count());
    assert!(r2_ranged.term_row_group_count() > 0);
    assert!(r2_ranged.field_dictionary_bytes("trace_id").unwrap() > 0);

    let probe1 = FileBloomProbe::open_sidecar(CountingSource::new(i1.clone())).unwrap();
    let probe2 = FileBloomProbe::open_sidecar(CountingSource::new(i2.clone())).unwrap();
    assert_eq!(probe2.layout_gen(), 3);
    assert_eq!(probe1.has_blob(), probe2.has_blob());
    assert_eq!(
        probe2
            .probe(
                "trace_id",
                &[b"tid-001234-xyz".as_slice(), b"tid-nonexistent-999999".as_slice()],
                true
            )
            .unwrap(),
        Some(vec![true, false])
    );

    let repack_opts = crate::SidecarRepackOptions {
        sidecar_tail_zstd: true,
        sidecar_meta_fb: true,
        sidecar_meta_only: true,
        auto_bloom: crate::bloom::AutoBloomPolicy::default(),
        bloom_fpp: 0.01,
    };
    assert!(
        crate::repack_sidecar(
            CountingSource::new(d2.clone()),
            CountingSource::new(i2.clone()),
            &repack_opts,
        )
        .is_err()
    );

    let num_tok = numeric_value_token(&canonical_i64_text(200));
    let queries: Vec<(&str, VixQuery)> = vec![
        ("exact_single", VixQuery::Exact { field: "trace_id".into(), token: b"tid-004321-xyz".to_vec() }),
        ("exact_pair", VixQuery::Exact { field: "pair_id".into(), token: b"pid-00500".to_vec() }),
        ("exact_inline", VixQuery::Exact { field: "small_id".into(), token: b"sid-00123".to_vec() }),
        ("exact_bitpack", VixQuery::Exact { field: "service".into(), token: b"gateway".to_vec() }),
        ("exact_complement", VixQuery::Exact { field: "env".into(), token: b"prod".to_vec() }),
        ("exact_bitset", VixQuery::Exact { field: "level".into(), token: b"INFO".to_vec() }),
        ("exact_dense_all", VixQuery::Exact { field: "always".into(), token: b"constant-all".to_vec() }),
        ("exact_miss", VixQuery::Exact { field: "trace_id".into(), token: b"tid-missing".to_vec() }),
        ("exact_numeric", VixQuery::Exact { field: "latency".into(), token: num_tok }),
        ("exact_empty_str", VixQuery::Exact { field: "nullable".into(), token: Vec::new() }),
        ("prefix_named", VixQuery::Prefix { field: Some("trace_id".into()), prefix: b"tid-0012".to_vec() }),
        ("prefix_unscoped", VixQuery::Prefix { field: None, prefix: b"sid-0001".to_vec() }),
        ("contains_cs", VixQuery::Contains { field: Some("nullable".into()), needle: "中文-3".as_bytes().to_vec(), case_insensitive: false }),
        ("contains_ci", VixQuery::Contains { field: Some("service".into()), needle: b"GATE".to_vec(), case_insensitive: true }),
        ("contains_unscoped", VixQuery::Contains { field: None, needle: b"00432".to_vec(), case_insensitive: false }),
        ("regex_named", VixQuery::Regex { field: Some("service".into()), pattern: "(api|auth)".into() }),
        ("fuzzy_d1", VixQuery::Fuzzy { token: "gatewaz".into(), distance: 1 }),
        ("token_any_field", VixQuery::TokenAnyField { token: b"timeout".to_vec() }),
        ("fts_and", VixQuery::FullText {
            fields: vec!["body".into()],
            query: Box::new(VixQuery::And(vec![
                VixQuery::TokenAnyField { token: b"502".to_vec() },
                VixQuery::TokenAnyField { token: b"timeout".to_vec() },
            ])),
        }),
        ("key_exists_partial", VixQuery::KeyExists { path: "nullable".into() }),
        ("key_exists_miss", VixQuery::KeyExists { path: "no_such_col".into() }),
        ("all", VixQuery::All),
        ("nothing", VixQuery::Nothing),
        ("not_env", VixQuery::Not(Box::new(VixQuery::Exact { field: "env".into(), token: b"prod".to_vec() }))),
        ("and_comp_rare", VixQuery::And(vec![
            VixQuery::Exact { field: "env".into(), token: b"prod".to_vec() },
            VixQuery::Exact { field: "small_id".into(), token: b"sid-00050".to_vec() },
        ])),
        ("and_3_terms", VixQuery::And(vec![
            VixQuery::Exact { field: "env".into(), token: b"prod".to_vec() },
            VixQuery::Exact { field: "level".into(), token: b"INFO".to_vec() },
            VixQuery::Exact { field: "service".into(), token: b"api".to_vec() },
        ])),
        ("and_with_prefix", VixQuery::And(vec![
            VixQuery::Exact { field: "level".into(), token: b"INFO".to_vec() },
            VixQuery::Prefix { field: Some("trace_id".into()), prefix: b"tid-001".to_vec() },
        ])),
        ("or_in_list", VixQuery::Or(vec![
            VixQuery::Exact { field: "trace_id".into(), token: b"tid-000001-xyz".to_vec() },
            VixQuery::Exact { field: "trace_id".into(), token: b"tid-000500-xyz".to_vec() },
            VixQuery::Exact { field: "trace_id".into(), token: b"tid-003333-xyz".to_vec() },
            VixQuery::Exact { field: "small_id".into(), token: b"sid-00005".to_vec() },
            VixQuery::Exact { field: "service".into(), token: b"auth".to_vec() },
        ])),
        ("or_with_dense_all", VixQuery::Or(vec![
            VixQuery::Exact { field: "always".into(), token: b"constant-all".to_vec() },
            VixQuery::Exact { field: "service".into(), token: b"api".to_vec() },
        ])),
    ];

    for (name, q) in &queries {
        let b1 = r1_mem.eval(q).unwrap();
        let b2m = r2_mem.eval(q).unwrap();
        let b2r = r2_ranged.eval(q).unwrap();
        assert_eq!(b1, b2m, "mem eval mismatch on {name}");
        assert_eq!(b1, b2r, "ranged eval mismatch on {name}");
        assert_eq!(
            r1_mem.count(q).unwrap(),
            r2_ranged.count(q).unwrap(),
            "count mismatch on {name}"
        );
    }

    assert_eq!(
        r1_mem.field_value_counts("service").unwrap(),
        r2_ranged.field_value_counts("service").unwrap()
    );
    assert_eq!(
        r1_mem.field_value_top_k("service", 3, false).unwrap(),
        r2_ranged.field_value_top_k("service", 3, false).unwrap()
    );
    assert_eq!(
        r1_mem.field_value_top_k("service", 3, true).unwrap(),
        r2_ranged.field_value_top_k("service", 3, true).unwrap()
    );
    assert_eq!(
        r1_mem.field_value_head("service", 3, false).unwrap(),
        r2_ranged.field_value_head("service", 3, false).unwrap()
    );
    assert_eq!(
        r1_mem.field_value_head("service", 3, true).unwrap(),
        r2_ranged.field_value_head("service", 3, true).unwrap()
    );
    assert_eq!(
        r1_mem.field_distinct_string_terms("service").unwrap(),
        r2_ranged.field_distinct_string_terms("service").unwrap()
    );
    let filt = r1_mem
        .eval(&VixQuery::Exact {
            field: "level".into(),
            token: b"INFO".to_vec(),
        })
        .unwrap();
    assert_eq!(
        r1_mem.field_value_counts_filtered("service", &filt, 100).unwrap(),
        r2_ranged.field_value_counts_filtered("service", &filt, 100).unwrap()
    );
    assert_eq!(
        r1_mem.term_counts_by_field().unwrap().len(),
        r2_ranged.term_counts_by_field().unwrap().len()
    );

    for (label, field, tok) in [
        ("bitpack", "service", b"gateway".as_slice()),
        ("complement", "env", b"prod".as_slice()),
        ("bitset", "level", b"INFO".as_slice()),
    ] {
        let q = VixQuery::Exact {
            field: field.into(),
            token: tok.to_vec(),
        };
        let c1 = r1_mem.single_term_plist_cursor(&q).unwrap().expect("v1 cursor");
        let c2m = r2_mem.single_term_plist_cursor(&q).unwrap().expect("v2 mem cursor");
        let c2r = r2_ranged.single_term_plist_cursor(&q).unwrap().expect("v2 ranged cursor");
        assert_eq!(c1.doc_count(), c2m.doc_count(), "{label} doc_count");
        assert_eq!(c1.doc_count(), c2r.doc_count(), "{label} ranged doc_count");

        let targets = [0u32, 1, 127, 128, 1500, 4096, 4097, 5999, 6000];
        assert_eq!(c1.ranks(&targets).unwrap(), c2m.ranks(&targets).unwrap(), "{label} mem ranks");
        assert_eq!(c1.ranks(&targets).unwrap(), c2r.ranks(&targets).unwrap(), "{label} ranged ranks");

        let collect_range = |c: &crate::PlistCursor, lo: u32, hi: u32| -> Vec<u32> {
            let mut v = Vec::new();
            c.for_each_in_range(lo, hi, |d| {
                v.push(d);
                Ok(())
            })
            .unwrap();
            v
        };
        assert_eq!(collect_range(&c1, 300, 5200), collect_range(&c2m, 300, 5200), "{label} mem range");
        assert_eq!(collect_range(&c1, 300, 5200), collect_range(&c2r, 300, 5200), "{label} ranged range");
        assert_eq!(
            c1.take_first_n_in_range(100, 5500, 30, false).unwrap(),
            c2r.take_first_n_in_range(100, 5500, 30, false).unwrap(),
            "{label} take_first_n desc"
        );
        assert_eq!(
            c1.take_first_n_in_range(100, 5500, 30, true).unwrap(),
            c2r.take_first_n_in_range(100, 5500, 30, true).unwrap(),
            "{label} take_first_n asc"
        );
    }

    let mut t1 = Vec::new();
    r1_mem
        .for_each_term(&mut |k, dc, ids| {
            t1.push((k.to_vec(), dc, ids.to_vec()));
            Ok(())
        })
        .unwrap();
    let mut t2 = Vec::new();
    r2_ranged
        .for_each_term(&mut |k, dc, ids| {
            t2.push((k.to_vec(), dc, ids.to_vec()));
            Ok(())
        })
        .unwrap();
    assert_eq!(t1, t2, "for_each_term parity mismatch!");

    let mut r2_demotable = VixReader::open_ranged_with_index_sidecar_first(
        CountingSource::new(d2),
        Some(CountingSource::new(i2)),
        true,
    )
    .unwrap();
    let mem_open = r2_demotable.memory_size();
    let _ = r2_demotable
        .eval(&VixQuery::Exact {
            field: "trace_id".into(),
            token: b"tid-000100-xyz".to_vec(),
        })
        .unwrap();
    let mem_after_eval = r2_demotable.memory_size();
    assert!(
        mem_after_eval > mem_open,
        "vxi_v2 block cache growth must be accounted in VixReader::memory_size (open={mem_open}, after_eval={mem_after_eval})"
    );
    let released = r2_demotable.demote();
    let mem_after_demote = r2_demotable.memory_size();
    assert!(released > 0, "demote must release vxi_v2 cached blocks");
    assert!(
        mem_after_demote <= mem_open && mem_after_demote > 0,
        "demote must shrink cleanly without underflow (open={mem_open}, after_eval={mem_after_eval}, released={released}, after_demote={mem_after_demote})"
    );
    assert_eq!(
        r2_demotable
            .eval(&VixQuery::Exact {
                field: "trace_id".into(),
                token: b"tid-000100-xyz".to_vec(),
            })
            .unwrap(),
        r1_mem
            .eval(&VixQuery::Exact {
                field: "trace_id".into(),
                token: b"tid-000100-xyz".to_vec(),
            })
            .unwrap()
    );
    // Second demote cycle after re-populating caches must converge identically without drift.
    let _ = r2_demotable.demote();
    assert_eq!(
        r2_demotable.memory_size(),
        mem_after_demote,
        "repeated vxi_v2 eval+demote cycles must not drift or underflow ReaderMemory"
    );
}

#[test]
fn vxi_v2_compaction_merge_mixed_v1_v2_parallel_table_spilled_and_empty() {
    use crate::{DocIdMap, VixQuery, VixReader, VixWriter, VixWriterOptions};
    let (schema, ts_a, cols_a, src_a) = build_test_docs_batch(0, 1_500);
    let (_, ts_b, cols_b, src_b) = build_test_docs_batch(1_500, 1_500);

    let build_one = |ts: &arrow::array::Int64Array,
                     cols: &[(String, arrow::array::ArrayRef)],
                     src: &arrow::array::StringArray,
                     vxi_v2: bool,
                     spill_dir: Option<std::path::PathBuf>|
     -> (Bytes, Bytes) {
        let opts = VixWriterOptions {
            fts_field_names: vec!["body".into()],
            bloom_field_names: vec!["trace_id".into()],
            bloom_composite: true,
            postings_plist_min_docs: 32,
            sidecar_tail_zstd: true,
            columns_complete: true,
            merge_kway_threads: 4,
            term_spill_bytes: if spill_dir.is_some() { 4096 } else { 0 },
            term_spill_dir: spill_dir,
            vxi_v2,
            ..Default::default()
        };
        let mut w = VixWriter::new(&schema, opts, false);
        w.push_docs_rows(ts, cols, src, None).unwrap();
        let (data, index) = w.finish().unwrap();
        (Bytes::from(data), Bytes::from(index.unwrap()))
    };

    let (da_v1, ia_v1) = build_one(&ts_a, &cols_a, &src_a, false, None);
    let (db_v2, ib_v2) = build_one(&ts_b, &cols_b, &src_b, true, None);
    let tmp_spill = tempfile::tempdir().unwrap();
    let (db_spilled, ib_spilled) =
        build_one(&ts_b, &cols_b, &src_b, true, Some(tmp_spill.path().to_path_buf()));

    let ra_v1 = VixReader::open_with_index(da_v1, Some(ia_v1)).unwrap();
    let rb_v2 = VixReader::open_with_index(db_v2, Some(ib_v2)).unwrap();
    let rb_spilled = VixReader::open_with_index(db_spilled, Some(ib_spilled)).unwrap();
    assert_eq!(rb_v2.debug_all_terms().unwrap(), rb_spilled.debug_all_terms().unwrap());

    let merge_pair = |in0: &VixReader,
                      in1: &VixReader,
                      maps: &[DocIdMap],
                      out_vxi_v2: bool|
     -> VixReader {
        let opts = VixWriterOptions {
            fts_field_names: vec!["body".into()],
            bloom_field_names: vec!["trace_id".into()],
            bloom_composite: true,
            postings_plist_min_docs: 32,
            sidecar_tail_zstd: true,
            columns_complete: true,
            merge_kway_threads: 4,
            vxi_v2: out_vxi_v2,
            ..Default::default()
        };
        let mut w = VixWriter::new(&schema, opts, false);
        w.merge_input_indexes(&[in0, in1], maps, 3_000).unwrap();
        w.push_docs_rows_unindexed(&ts_a, &cols_a, &src_a, None).unwrap();
        w.push_docs_rows_unindexed(&ts_b, &cols_b, &src_b, None).unwrap();
        let (data, index) = w.finish().unwrap();
        VixReader::open_with_index(Bytes::from(data), index.map(Bytes::from)).unwrap()
    };

    let offset_maps = [DocIdMap::Offset(0), DocIdMap::Offset(1_500)];
    let merged_ref_v1 = merge_pair(&ra_v1, &rb_v2, &offset_maps, false);
    let merged_mixed_v2 = merge_pair(&ra_v1, &rb_v2, &offset_maps, true);
    assert_eq!(merged_ref_v1.layout_gen(), 2);
    assert_eq!(merged_mixed_v2.layout_gen(), 3);
    assert_eq!(
        merged_ref_v1.debug_all_terms().unwrap(),
        merged_mixed_v2.debug_all_terms().unwrap(),
        "mixed v1+v2 -> v2 offset merge must match v1 reference bit-for-bit!"
    );

    let table_a: Vec<u32> = (0..1_500u32).map(|i| i * 2).collect();
    let table_b: Vec<u32> = (0..1_500u32).map(|i| i * 2 + 1).collect();
    let table_maps = [DocIdMap::Table(table_a), DocIdMap::Table(table_b)];
    let merged_v2_ref = merge_pair(&rb_v2, &rb_spilled, &table_maps, false);
    let merged_v2_out = merge_pair(&rb_v2, &rb_spilled, &table_maps, true);
    assert_eq!(
        merged_v2_ref.debug_all_terms().unwrap(),
        merged_v2_out.debug_all_terms().unwrap(),
        "v2+v2 -> v2 interleaved Table merge must match bit-for-bit!"
    );

    let empty_opts = VixWriterOptions {
        vxi_v2: true,
        sidecar_tail_zstd: true,
        ..Default::default()
    };
    let empty_w = VixWriter::new(&schema, empty_opts, false);
    let (empty_data, empty_idx) = empty_w.finish().unwrap();
    let empty_r = VixReader::open_with_index(
        Bytes::from(empty_data),
        empty_idx.map(Bytes::from),
    )
    .unwrap();
    assert_eq!(empty_r.row_count(), 0);
    assert_eq!(empty_r.term_count(), 0);
    assert_eq!(
        empty_r
            .eval(&VixQuery::Exact {
                field: "service".into(),
                token: b"api".to_vec(),
            })
            .unwrap()
            .count_set_bits(),
        0
    );
}

#[test]
fn vxi_v2_corrupt_and_truncated_inputs_never_panic() {
    assert!(parse_posting_v2_header(&[]).is_err());
    assert!(parse_posting_v2_header(&[99]).is_err());
    assert!(parse_posting_v2_header(&[0, 1, 0, 0]).is_err());
    let mut bad_skip = vec![0u8];
    bad_skip.extend_from_slice(&128u32.to_le_bytes());
    bad_skip.extend_from_slice(&u32::MAX.to_le_bytes());
    assert!(parse_posting_v2_header(&bad_skip).is_err());
    let mut bad_bits = vec![0u8];
    bad_bits.extend_from_slice(&128u32.to_le_bytes());
    bad_bits.extend_from_slice(&0u32.to_le_bytes());
    bad_bits.push(33u8);
    assert!(decode_posting_v2_all(&bad_bits, 1000).is_err());
    let mut bad_bs = vec![2u8];
    bad_bs.extend_from_slice(&1000u32.to_le_bytes());
    bad_bs.extend_from_slice(&1u32.to_le_bytes());
    bad_bs.push(2u8);
    assert!(decode_posting_v2_all(&bad_bs, 1000).is_err());

    let mut bad_dict = b"O2D3".to_vec();
    bad_dict.extend_from_slice(&u32::MAX.to_le_bytes());
    bad_dict.extend_from_slice(&0u32.to_le_bytes());
    assert!(DictV2Index::parse_raw(&bad_dict).is_err());

    let mut bad_tdir = b"O2T2".to_vec();
    bad_tdir.extend_from_slice(&100u32.to_le_bytes());
    bad_tdir.extend_from_slice(&4096u32.to_le_bytes());
    bad_tdir.extend_from_slice(&u32::MAX.to_le_bytes());
    assert!(TermsV2Dir::parse(&bad_tdir).is_err());

    assert!(super::terms_v2::decode_doc_count_block(&[33u8; 64], 128).is_err());
    assert!(VxiV2Reader::open_mem(Bytes::from_static(b"tiny")).is_err());
    assert!(
        VxiV2Reader::open_ranged(CountingSource::new(Bytes::from_static(b"tiny")))
            .is_err()
    );
}

#[test]
fn vxi_v2_many_slot_blocks_over_cache_cap_and_large_multi_ordinal_and() {
    // 550,000 terms = 135 slot blocks (> SLOT_CACHE_CAP = 128)!
    // Proves `load_doc_counts_and_slots_batched` never self-evicts blocks in the same batch,
    // AND multi-ordinal AND across thousands of terms completes in milliseconds via O(1) bitset!
    let row_count = 40_000u32;
    let total_terms = 550_000u32;
    let mut w = VxiV2Writer::new(row_count, VxiV2WriteOptions::default()).unwrap();
    w.set_fields(&[FieldEntry {
        name: "f".to_string(),
        types: FieldTypeFlags::TERM,
    }])
    .unwrap();
    let mut leaf0_ords = Vec::new();
    let mut leaf1_ords = Vec::new();
    for i in 0..total_terms {
        let tok = format!("k-{i:06}");
        let d0 = i % row_count;
        let d1 = (i + 7) % row_count;
        if i % 200 == 0 {
            // ~2,750 terms spread across ALL 135 slot blocks!
            let (a, b) = if d0 < d1 { (d0, d1) } else { (d1, d0) };
            w.push_term(&ckey(0, tok.as_bytes()), &[a, b]).unwrap();
            leaf0_ords.push(u64::from(i));
        } else if i % 200 == 1 {
            let (a, b) = if d0 < d1 { (d0, d1) } else { (d1, d0) };
            w.push_term(&ckey(0, tok.as_bytes()), &[a, b]).unwrap();
            leaf1_ords.push(u64::from(i));
        } else {
            w.push_term(&ckey(0, tok.as_bytes()), &[d0]).unwrap();
        }
    }
    let fin = w.finish().unwrap();
    let rdr = VxiV2Reader::open_ranged(CountingSource::new(Bytes::from(fin.sidecar_bytes))).unwrap();
    assert!(rdr.terms_dir().slot_blocks.len() > 130);

    // 1. Must NOT fail with "slot block missing" when touching all 135 slot blocks at once!
    let counts = rdr.read_doc_counts(&leaf0_ords).unwrap();
    assert_eq!(counts.len(), leaf0_ords.len());
    assert!(counts.iter().all(|&c| c == 2));

    // 2. Multi-ordinal AND across 2,750 x 2,750 terms across all 135 slot blocks must be fast & exact!
    let t0 = std::time::Instant::now();
    let bm = rdr
        .intersect_ordinal_leaves(&[&leaf0_ords, &leaf1_ords])
        .unwrap()
        .unwrap();
    let elapsed_ms = t0.elapsed().as_millis();
    let bm0 = rdr.postings_union_into(&leaf0_ords, true).unwrap();
    let bm1 = rdr.postings_union_into(&leaf1_ords, true).unwrap();
    let expected = &bm0 & &bm1;
    assert_eq!(bm, expected, "multi-ordinal bitset AND mismatch!");
    assert!(
        elapsed_ms < 2_000,
        "multi-ordinal AND across 135 slot blocks took {elapsed_ms}ms (expected < 2000ms)"
    );
}

#[test]
fn vxi_v2_multi_leaf_and_batches_small_external_plists_into_single_rtt() {
    // Mimic `P2`: AND(service_name='svc-auth' [1 external plist],
    // match_all('error') [3 external plists across FTS fields]).
    // Both leaves' external plists must be fetched in ONE single `plist_v2` RTT!
    let row_count = 200_000u32;
    let mut w = VxiV2Writer::new(row_count, VxiV2WriteOptions::default()).unwrap();
    w.set_fields(&[
        FieldEntry {
            name: "service_name".to_string(),
            types: FieldTypeFlags::TERM,
        },
        FieldEntry {
            name: "body".to_string(),
            types: FieldTypeFlags::FTS,
        },
        FieldEntry {
            name: "level".to_string(),
            types: FieldTypeFlags::FTS,
        },
        FieldEntry {
            name: "msg".to_string(),
            types: FieldTypeFlags::FTS,
        },
    ])
    .unwrap();
    // Each term gets >= 1,000 docs so its posting goes to `ExternalPlist` (not Inline).
    // Large enough to exceed the eager tail so `plist_v2` is strictly fetched via `fetch_many`.
    let svc_docs: Vec<u32> = (0..row_count).step_by(5).collect();
    let err_body: Vec<u32> = (0..row_count).step_by(4).collect();
    let err_level: Vec<u32> = (0..row_count).step_by(7).collect();
    let err_msg: Vec<u32> = (0..row_count).step_by(9).collect();
    let mut items: Vec<(Vec<u8>, u8, Vec<u32>)> = vec![
        (ckey(0, b"svc-auth"), 0, svc_docs),
        (ckey(1, b"error"), 1, err_body),
        (ckey(2, b"error"), 2, err_level),
        (ckey(3, b"error"), 3, err_msg),
    ];
    // Push enough extra padding terms so the sidecar exceeds 512 KiB and `plist_v2` is outside tail.
    for i in 0..2000u32 {
        let pad_docs: Vec<u32> = (i..row_count).step_by(500).collect();
        items.push((ckey(0, format!("zpad-{i:04}").as_bytes()), 9, pad_docs));
    }
    items.sort_by(|a, b| a.0.cmp(&b.0));
    let mut svc_ord = 0u64;
    let mut err_ords = Vec::new();
    for (ord, (k, tag, docs)) in items.into_iter().enumerate() {
        w.push_term(&k, &docs).unwrap();
        if tag == 0 {
            svc_ord = ord as u64;
        } else if (1..=3).contains(&tag) {
            err_ords.push(ord as u64);
        }
    }
    let fin = w.finish().unwrap();
    assert!(fin.sidecar_bytes.len() > 300 * 1024);

    let src = CountingSource::new(Bytes::from(fin.sidecar_bytes));
    let rdr = VxiV2Reader::open_ranged(Arc::clone(&src) as Arc<dyn VixRangeSource>).unwrap();
    // Warm terms_v2 so we isolate strictly the `plist_v2` RTT count during `intersect_ordinal_leaves`.
    let mut warm_ords = vec![svc_ord];
    warm_ords.extend_from_slice(&err_ords);
    let _ = rdr.read_doc_counts(&warm_ords).unwrap();
    let calls_before = src.fetches.load(Ordering::Relaxed);
    let bm = rdr
        .intersect_ordinal_leaves(&[&[svc_ord][..], err_ords.as_slice()])
        .unwrap()
        .unwrap();
    let calls_after = src.fetches.load(Ordering::Relaxed);
    let plist_rtts = calls_after - calls_before;
    assert!(
        plist_rtts <= 2,
        "expected 1 slot-block RTT + 1 batched plist RTT (<= 2 total), got {plist_rtts}"
    );
    // Verify exact intersection parity
    let bm_svc = rdr.postings_union_into(&[svc_ord], true).unwrap();
    let bm_err = rdr.postings_union_into(&err_ords, true).unwrap();
    assert_eq!(bm, &bm_svc & &bm_err);
}

#[test]
fn vxi_v2_streaming_postings_parity_all_codecs_and_non_aligned_row_counts() {
    use arrow::buffer::{BooleanBuffer, Buffer, MutableBuffer};

    use crate::vxi_v2::postings_v2::{
        count_posting_v2_filtered, decode_posting_v2_complement, intersect_posting_v2_into_bitset,
        intersect_posting_v2_or_into_bitset, union_posting_v2_into_bitset,
    };

    for &row_count in &[1u32, 63, 64, 65, 4_097, 65_537, 150_003] {
        let n = row_count as usize;
        let n_words = n.div_ceil(64);

        let all: Vec<u32> = (0..row_count).collect();
        let high_freq: Vec<u32> = (0..row_count).filter(|&i| i % 500 != 17).collect();
        let sparse: Vec<u32> = (0..row_count).step_by(97.min(n.max(1))).collect();
        let medium: Vec<u32> = (0..row_count).filter(|&i| (i % 5) < 2).collect();

        let cases: Vec<(&str, Vec<u32>, Vec<u8>)> = vec![
            ("dense_all", all.clone(), encode_posting_v2(&all, row_count).unwrap()),
            (
                "complement",
                high_freq.clone(),
                encode_posting_v2(&high_freq, row_count).unwrap(),
            ),
            (
                "sparse",
                sparse.clone(),
                encode_posting_v2(&sparse, row_count).unwrap(),
            ),
            (
                "medium",
                medium.clone(),
                encode_posting_v2(&medium, row_count).unwrap(),
            ),
        ];

        // Build a deterministic filter with a non-zero bit offset to exercise `BitChunks` alignment.
        let padded_len = n + 13;
        let mut fbuf = MutableBuffer::from_len_zeroed(padded_len.div_ceil(8));
        for i in 0..padded_len {
            if (i * 7 + 3) % 11 < 4 {
                fbuf.as_slice_mut()[i >> 3] |= 1u8 << (i & 7);
            }
        }
        let filter_full = BooleanBuffer::new(Buffer::from(fbuf), 0, padded_len);
        let filter = filter_full.slice(13, n);

        // Initial candidate bitset for in-place intersection & multi-ordinal OR-intersection.
        let mut base_bits = vec![0u64; n_words];
        for i in 0..n {
            if (i % 3) != 1 {
                base_bits[i >> 6] |= 1u64 << (i & 63);
            }
        }

        for (label, expected_ids, encoded) in &cases {
            // 1. union_posting_v2_into_bitset (into empty AND into pre-populated bitset)
            let mut dst = vec![0u64; n_words];
            union_posting_v2_into_bitset(encoded, row_count, &mut dst).unwrap();
            let got: Vec<u32> = (0..n)
                .filter(|&i| (dst[i >> 6] & (1u64 << (i & 63))) != 0)
                .map(|i| i as u32)
                .collect();
            assert_eq!(got, *expected_ids, "union mismatch for {label} rows={row_count}");

            let mut merged = base_bits.clone();
            union_posting_v2_into_bitset(encoded, row_count, &mut merged).unwrap();
            for i in 0..n {
                let in_base = (base_bits[i >> 6] & (1u64 << (i & 63))) != 0;
                let in_post = (dst[i >> 6] & (1u64 << (i & 63))) != 0;
                let in_merged = (merged[i >> 6] & (1u64 << (i & 63))) != 0;
                assert_eq!(
                    in_merged,
                    in_base || in_post,
                    "union-into-nonempty mismatch at {i} for {label} rows={row_count}"
                );
            }

            // 2. intersect_posting_v2_into_bitset (in-place)
            let mut cand = base_bits.clone();
            let cnt = intersect_posting_v2_into_bitset(encoded, row_count, &mut cand).unwrap();
            let mut expected_cnt = 0usize;
            for i in 0..n {
                let exp = ((base_bits[i >> 6] & (1u64 << (i & 63))) != 0)
                    && ((dst[i >> 6] & (1u64 << (i & 63))) != 0);
                let actual = (cand[i >> 6] & (1u64 << (i & 63))) != 0;
                assert_eq!(
                    actual, exp,
                    "in-place intersect mismatch at {i} for {label} rows={row_count}"
                );
                if exp {
                    expected_cnt += 1;
                }
            }
            assert_eq!(cnt, expected_cnt, "intersect count mismatch for {label} rows={row_count}");

            // 3. intersect_posting_v2_or_into_bitset
            let mut next = vec![0u64; n_words];
            intersect_posting_v2_or_into_bitset(encoded, row_count, &base_bits, &mut next)
                .unwrap();
            assert_eq!(
                next, cand,
                "or-intersect mismatch for {label} rows={row_count}"
            );

            // 4. count_posting_v2_filtered (non-zero slice offset!)
            let got_hits = count_posting_v2_filtered(encoded, row_count, &filter).unwrap();
            let exp_hits = expected_ids
                .iter()
                .filter(|&&d| filter.value(d as usize))
                .count() as u64;
            assert_eq!(
                got_hits, exp_hits,
                "filtered count mismatch for {label} rows={row_count}"
            );

            // 5. decode_posting_v2_complement when complement-encoded
            if encoded[0] == POSTING_CODEC_COMPLEMENT_BITPACK_SKIP {
                let absent = decode_posting_v2_complement(encoded, row_count, n)
                    .unwrap()
                    .expect("complement blob must decode");
                let exp_absent: Vec<u32> = (0..row_count)
                    .filter(|d| expected_ids.binary_search(d).is_err())
                    .collect();
                assert_eq!(absent, exp_absent, "complement absent mismatch rows={row_count}");
            }
        }
    }
}

#[test]
fn vxi_v2_complement_x_complement_and_vpc_flow_query_shape_bounded_memory() {
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    use crate::{
        VixError, VixQuery, VixReadOperation, VixReader, VixWriter, VixWriterOptions,
        with_read_operation,
    };

    struct TrackingBudget {
        limit: AtomicUsize,
        peak: AtomicUsize,
    }
    impl TrackingBudget {
        fn new(limit: usize) -> Arc<Self> {
            Arc::new(Self {
                limit: AtomicUsize::new(limit),
                peak: AtomicUsize::new(0),
            })
        }
        fn reset_peak(&self) {
            self.peak.store(0, Ordering::SeqCst);
        }
    }
    impl VixReadOperation for TrackingBudget {
        fn is_cancelled(&self) -> bool {
            false
        }
        fn check_memory(&self, owned_bytes: usize) -> crate::Result<()> {
            self.peak.fetch_max(owned_bytes, Ordering::SeqCst);
            if owned_bytes > self.limit.load(Ordering::SeqCst) {
                return Err(VixError::Callback(anyhow::anyhow!(
                    "budget exceeded: {owned_bytes} > {}",
                    self.limit.load(Ordering::SeqCst)
                )));
            }
            Ok(())
        }
    }

    // Reproduce the prod `aws_vpc_flow_logs` query shape at 120,000 rows:
    // - `action`: 99.95% "ACCEPT" (ComplementBitPack4xSkip)
    // - `srcport`: present on 99.97% rows, omitted (NULL) on 0.03% (KeyExists -> ComplementBitPack4xSkip)
    // - `protocol`: 60% "6" (ChunkedBitset), 40% "17"
    // - `dstaddr`, `interface_id`, `dstport`: sparse BitPack4xSkip
    const ROWS: usize = 120_000;
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("action", DataType::Utf8, false),
        Field::new("srcport", DataType::Utf8, true),
        Field::new("protocol", DataType::Utf8, false),
        Field::new("dstaddr", DataType::Utf8, false),
        Field::new("interface_id", DataType::Utf8, false),
        Field::new("dstport", DataType::Utf8, false),
    ]));

    let actions: Vec<&str> = (0..ROWS)
        .map(|i| if i % 2000 == 13 { "REJECT" } else { "ACCEPT" })
        .collect();
    let srcports: Vec<Option<String>> = (0..ROWS)
        .map(|i| {
            if i % 3500 == 7 {
                None
            } else if i % 19 == 0 {
                Some("80".to_string())
            } else if i % 23 == 0 {
                Some("443".to_string())
            } else {
                Some(format!("{}", 10_000 + (i % 500)))
            }
        })
        .collect();
    let protocols: Vec<&str> = (0..ROWS)
        .map(|i| if i % 5 < 3 { "6" } else { "17" })
        .collect();
    let dstaddrs: Vec<String> = (0..ROWS)
        .map(|i| format!("10.0.{}.{}", (i / 250) % 2, i % 250))
        .collect();
    let enis: Vec<String> = (0..ROWS).map(|i| format!("eni-{:02}", i % 40)).collect();
    let dstports: Vec<String> = (0..ROWS)
        .map(|i| match i % 20 {
            0 => "80".to_string(),
            1 => "443".to_string(),
            2 => "9180".to_string(),
            3 => "9181".to_string(),
            other => format!("{}", 20_000 + other),
        })
        .collect();

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(1..=ROWS as i64)),
            Arc::new(StringArray::from(actions.clone())),
            Arc::new(StringArray::from(srcports.clone())),
            Arc::new(StringArray::from(protocols.clone())),
            Arc::new(StringArray::from(dstaddrs.clone())),
            Arc::new(StringArray::from(enis.clone())),
            Arc::new(StringArray::from(dstports.clone())),
        ],
    )
    .unwrap();

    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            vxi_v2: true,
            ..Default::default()
        },
        false,
    );
    writer
        .push_batch_with_source(
            &batch,
            &StringArray::from_iter_values(std::iter::repeat_n("{}", ROWS)),
            None,
        )
        .unwrap();
    let (data_bytes, index_bytes) = writer.finish().unwrap();
    let data_src = CountingSource::new(Bytes::from(data_bytes));
    let index_src = CountingSource::new(Bytes::from(index_bytes.expect("vxi_v2 sidecar")));
    let reader = VixReader::open_ranged_with_index_sidecar_first(
        Arc::clone(&data_src) as Arc<dyn VixRangeSource>,
        Some(Arc::clone(&index_src) as Arc<dyn VixRangeSource>),
        true,
    )
    .unwrap();
    assert!(reader.is_vxi_v2(), "writer must produce vxi_v2 sidecar");

    let exact = |f: &str, v: &str| VixQuery::Exact {
        field: f.to_string(),
        token: v.as_bytes().to_vec(),
    };

    // 1. Worst-case Complement ∩ Complement (no selective IN leaf):
    //    Must NOT expand either 99.95% posting into a `Vec<u32>` (which would be 480 KiB x 2)!
    let dense_only_query = VixQuery::And(vec![
        exact("action", "ACCEPT"),
        VixQuery::KeyExists {
            path: "srcport".to_string(),
        },
    ]);
    let budget = TrackingBudget::new(usize::MAX);
    let budget_op: Arc<dyn VixReadOperation> = budget.clone();
    // Warm metadata caches once before measuring query delta.
    let warm_bm = with_read_operation(Arc::clone(&budget_op), || reader.eval(&dense_only_query))
        .unwrap();
    let retained_after_warm = reader.memory_size();
    budget.reset_peak();
    let bm_dense = with_read_operation(Arc::clone(&budget_op), || reader.eval(&dense_only_query))
        .unwrap();
    assert_eq!(bm_dense, warm_bm);
    for i in 0..ROWS {
        let exp = actions[i] == "ACCEPT" && srcports[i].is_some();
        assert_eq!(bm_dense.value(i), exp, "Complement x Complement mismatch at {i}");
    }
    let peak_delta = budget
        .peak
        .load(Ordering::SeqCst)
        .saturating_sub(retained_after_warm);
    let full_vec_u32_bytes = ROWS * std::mem::size_of::<u32>(); // 480 KiB
    assert!(
        peak_delta < full_vec_u32_bytes / 4,
        "Complement x Complement delta {peak_delta} bytes should stay well below a single Vec<u32> ({full_vec_u32_bytes} bytes)"
    );

    // 1b. Tight `ZO_VIX_EVAL_MAX_BYTES`-style budget MUST refuse `vxi_v2` evaluation cleanly!
    budget
        .limit
        .store(retained_after_warm + 1024, Ordering::SeqCst);
    let refused = with_read_operation(Arc::clone(&budget_op), || reader.eval(&dense_only_query));
    assert!(
        refused.is_err(),
        "vxi_v2 must honor ReaderMemory / ZO_VIX_EVAL_MAX_BYTES limit"
    );
    budget.limit.store(usize::MAX, Ordering::SeqCst);

    // 2. Full VPC flow query shape (with `eval_and` pure-point `Or` lifting + `NOT IN`):
    let vpc_query = VixQuery::And(vec![
        exact("action", "ACCEPT"),
        VixQuery::KeyExists {
            path: "srcport".to_string(),
        },
        VixQuery::Or(vec![
            exact("dstaddr", "10.0.0.10"),
            exact("dstaddr", "10.0.1.25"),
        ]),
        VixQuery::Or(vec![
            exact("interface_id", "eni-02"),
            exact("interface_id", "eni-05"),
        ]),
        VixQuery::Or(vec![
            exact("dstport", "80"),
            exact("dstport", "443"),
            exact("dstport", "9180"),
            exact("dstport", "9181"),
        ]),
        exact("protocol", "6"),
        VixQuery::Not(Box::new(VixQuery::Or(vec![
            exact("srcport", "80"),
            exact("srcport", "443"),
        ]))),
    ]);
    let bm_vpc = with_read_operation(Arc::clone(&budget_op), || reader.eval(&vpc_query)).unwrap();
    for i in 0..ROWS {
        let exp = actions[i] == "ACCEPT"
            && srcports[i].is_some()
            && matches!(dstaddrs[i].as_str(), "10.0.0.10" | "10.0.1.25")
            && matches!(enis[i].as_str(), "eni-02" | "eni-05")
            && matches!(dstports[i].as_str(), "80" | "443" | "9180" | "9181")
            && protocols[i] == "6"
            && !matches!(srcports[i].as_deref(), Some("80") | Some("443"));
        assert_eq!(bm_vpc.value(i), exp, "VPC flow query mismatch at row {i}");
    }

    // 3. Pure-point `Or` missing all arms short-circuits in dictionary wave (ZERO postings IO!).
    let missing_in = VixQuery::And(vec![
        exact("action", "ACCEPT"),
        VixQuery::KeyExists {
            path: "srcport".to_string(),
        },
        VixQuery::Or(vec![
            exact("dstaddr", "192.0.2.1"),
            exact("dstaddr", "192.0.2.2"),
        ]),
    ]);
    // Open a fresh ranged reader so caches are cold, then verify `missing_in` reads <= 2 fetches
    // (dict wave only — never touches terms_v2 or plist_v2!).
    let fresh_idx = CountingSource::new(Bytes::clone(&index_src.data));
    let fresh_reader = VixReader::open_ranged_with_index_sidecar_first(
        Arc::clone(&data_src) as Arc<dyn VixRangeSource>,
        Some(Arc::clone(&fresh_idx) as Arc<dyn VixRangeSource>),
        true,
    )
    .unwrap();
    fresh_idx.reset();
    let bm_miss = fresh_reader.eval(&missing_in).unwrap();
    assert_eq!(bm_miss.count_set_bits(), 0);
    assert!(
        fresh_idx.fetches() <= 1,
        "missing lifted IN must short-circuit in 1 dict RTT with zero postings IO, got {} fetches",
        fresh_idx.fetches()
    );

    // 4. Preserve exact `FieldNotIndexed` semantics when an `Or` references an unindexed field:
    let absent_point_with_unindexed_or = VixQuery::And(vec![
        exact("dstaddr", "192.0.2.99"),
        VixQuery::Or(vec![
            exact("no_such_field", "a"),
            exact("no_such_field", "b"),
        ]),
    ]);
    assert_eq!(
        reader
            .eval(&absent_point_with_unindexed_or)
            .unwrap()
            .count_set_bits(),
        0,
        "absent Exact point must still short-circuit before unindexed Or composite"
    );
    let present_point_with_unindexed_or = VixQuery::And(vec![
        exact("action", "ACCEPT"),
        VixQuery::Or(vec![
            exact("no_such_field", "a"),
            exact("no_such_field", "b"),
        ]),
    ]);
    assert!(
        reader.eval(&present_point_with_unindexed_or).is_err(),
        "unindexed field in Or must still fail when preceding Exact points match"
    );

    // 5. Large Or (> 64 arms) stays in composites and produces exact parity.
    let large_or_arms: Vec<VixQuery> = (0..70)
        .map(|k| exact("dstaddr", &format!("10.0.0.{k}")))
        .collect();
    let large_or_query = VixQuery::And(vec![
        exact("action", "ACCEPT"),
        exact("protocol", "6"),
        VixQuery::Or(large_or_arms),
    ]);
    let bm_large = reader.eval(&large_or_query).unwrap();
    for i in 0..ROWS {
        let in_70 = (i / 250) % 2 == 0 && (i % 250) < 70;
        let exp = actions[i] == "ACCEPT" && protocols[i] == "6" && in_70;
        assert_eq!(bm_large.value(i), exp, "large >64-arm Or mismatch at row {i}");
    }
}

#[test]
fn vxi_v2_decode_permit_bounds_concurrency_and_never_wraps_io() {
    use std::{
        cell::Cell,
        sync::{Condvar, Mutex},
        time::Duration,
    };

    use crate::{VixReadOperation, with_read_operation};

    thread_local! {
        static THREAD_IN_DECODE: Cell<bool> = const { Cell::new(false) };
    }

    struct IoGuardSource {
        data: Bytes,
        io_during_decode: AtomicUsize,
    }
    impl VixRangeSource for IoGuardSource {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }
        fn fetch(&self, range: std::ops::Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            if THREAD_IN_DECODE.with(Cell::get) {
                self.io_during_decode.fetch_add(1, Ordering::SeqCst);
            }
            futures::future::ready(Ok(
                self.data.slice(range.start as usize..range.end as usize)
            ))
            .boxed()
        }
        fn fetch_many_sparse(
            &self,
            ranges: Vec<std::ops::Range<u64>>,
            _max_gap: u64,
        ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
            if THREAD_IN_DECODE.with(Cell::get) {
                self.io_during_decode.fetch_add(1, Ordering::SeqCst);
            }
            let out = ranges
                .into_iter()
                .map(|r| self.data.slice(r.start as usize..r.end as usize))
                .collect();
            futures::future::ready(Ok(out)).boxed()
        }
    }

    struct BoundedDecodeOp {
        limit: usize,
        state: Mutex<usize>,
        cv: Condvar,
        peak: AtomicUsize,
        acquisitions: AtomicUsize,
    }
    struct Permit {
        op: Arc<BoundedDecodeOp>,
    }
    impl Drop for Permit {
        fn drop(&mut self) {
            THREAD_IN_DECODE.with(|c| c.set(false));
            let mut used = self.op.state.lock().unwrap();
            *used -= 1;
            self.op.cv.notify_one();
        }
    }
    impl VixReadOperation for BoundedDecodeOp {
        fn is_cancelled(&self) -> bool {
            false
        }
        fn acquire_decode_permit(&self) -> crate::Result<Option<Box<dyn Send + Sync>>> {
            unreachable!("use Arc-wrapped wrapper below")
        }
    }
    struct ArcDecodeOp(Arc<BoundedDecodeOp>);
    impl VixReadOperation for ArcDecodeOp {
        fn is_cancelled(&self) -> bool {
            false
        }
        fn acquire_decode_permit(&self) -> crate::Result<Option<Box<dyn Send + Sync>>> {
            let mut used = self.0.state.lock().unwrap();
            while *used >= self.0.limit {
                used = self.0.cv.wait(used).unwrap();
            }
            *used += 1;
            self.0.peak.fetch_max(*used, Ordering::SeqCst);
            self.0.acquisitions.fetch_add(1, Ordering::SeqCst);
            drop(used);
            THREAD_IN_DECODE.with(|c| c.set(true));
            // Brief hold to ensure multiple contending threads actually overlap on the gate.
            std::thread::sleep(Duration::from_millis(2));
            Ok(Some(Box::new(Permit {
                op: Arc::clone(&self.0),
            })))
        }
    }

    let row_count = 100_000u32;
    let mut w = VxiV2Writer::new(row_count, VxiV2WriteOptions::default()).unwrap();
    w.set_fields(&[FieldEntry {
        name: "f".to_string(),
        types: FieldTypeFlags::TERM,
    }])
    .unwrap();
    let hf_a: Vec<u32> = (0..row_count).filter(|&i| i % 500 != 1).collect();
    let hf_b: Vec<u32> = (0..row_count).filter(|&i| i % 700 != 2).collect();
    let med: Vec<u32> = (0..row_count).filter(|&i| i % 3 == 0).collect();
    let sparse: Vec<u32> = (0..row_count).step_by(400).collect();
    w.push_term(&ckey(0, b"a_hf"), &hf_a).unwrap();
    w.push_term(&ckey(0, b"b_hf"), &hf_b).unwrap();
    w.push_term(&ckey(0, b"c_med"), &med).unwrap();
    w.push_term(&ckey(0, b"d_sp"), &sparse).unwrap();
    // Add padding so plist_v2 sits outside the eager tail and triggers ranged fetches.
    for i in 0..1500u32 {
        let p: Vec<u32> = (i..row_count).step_by(600).collect();
        w.push_term(&ckey(0, format!("zpad-{i:04}").as_bytes()), &p)
            .unwrap();
    }
    let fin = w.finish().unwrap();

    let src = Arc::new(IoGuardSource {
        data: Bytes::from(fin.sidecar_bytes),
        io_during_decode: AtomicUsize::new(0),
    });
    let op_inner = Arc::new(BoundedDecodeOp {
        limit: 2,
        state: Mutex::new(0),
        cv: Condvar::new(),
        peak: AtomicUsize::new(0),
        acquisitions: AtomicUsize::new(0),
    });
    let filter = arrow::buffer::BooleanBuffer::new_set(row_count as usize);
    let hf_a_len = hf_a.len();
    let sparse_len = sparse.len();

    std::thread::scope(|s| {
        for t in 0..12 {
            let src = Arc::clone(&src);
            let op = Arc::new(ArcDecodeOp(Arc::clone(&op_inner)));
            let filter = filter.clone();
            s.spawn(move || {
                let rdr =
                    VxiV2Reader::open_ranged(Arc::clone(&src) as Arc<dyn VixRangeSource>).unwrap();
                with_read_operation(op as Arc<dyn VixReadOperation>, || match t % 3 {
                    0 => {
                        let bm = rdr
                            .intersect_ordinal_leaves(&[&[0u64][..], &[1u64][..], &[2u64][..]])
                            .unwrap()
                            .unwrap();
                        assert!(bm.count_set_bits() > 0);
                    }
                    1 => {
                        let bm = rdr
                            .intersect_ordinal_leaves(&[&[3u64][..], &[2u64, 0u64][..]])
                            .unwrap()
                            .unwrap();
                        assert_eq!(bm.count_set_bits(), sparse_len);
                    }
                    _ => {
                        let (_, hits) = rdr
                            .count_ordinals_filtered(&[0, 1, 2, 3], &filter)
                            .unwrap();
                        assert_eq!(hits[0], hf_a_len as u64);
                        assert_eq!(hits[3], sparse_len as u64);
                    }
                });
            });
        }
    });

    assert!(
        op_inner.acquisitions.load(Ordering::SeqCst) >= 12,
        "decode gate must be acquired across concurrent workers"
    );
    assert!(
        op_inner.peak.load(Ordering::SeqCst) <= 2,
        "decode concurrency exceeded gate limit 2: peak={}",
        op_inner.peak.load(Ordering::SeqCst)
    );
    assert_eq!(
        src.io_during_decode.load(Ordering::SeqCst),
        0,
        "blocking IO must never run while holding a decode permit"
    );
    assert_eq!(*op_inner.state.lock().unwrap(), 0, "all permits released");
}

#[test]
fn vxi_v2_ranged_tail_accounting_straddling_drop_demote_and_shared_fields() {
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    // Build a v4 data object + vxi_v2 sidecar (>200 KiB so we can test BOTH a straddling
    // eager tail and a whole-sidecar eager tail!) with binary `SidecarMeta` (`FieldTable::Flat`).
    let n_rows = 6_000usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("service", DataType::Utf8, true),
        Field::new("trace_id", DataType::Utf8, true),
    ]));
    let ts: Vec<i64> = (0..n_rows).map(|i| 1_700_000_000_000 - i as i64).collect();
    let svcs: Vec<String> = (0..n_rows).map(|i| format!("svc-{:02}", i % 16)).collect();
    // High-entropy tokens so zstd-compressed `dict_blocks_v2` + `terms_v2` exceed 200 KiB.
    let mut rng = 0x9e37_79b9_7f4a_7c15u64;
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let tids: Vec<String> = (0..n_rows)
        .map(|i| {
            format!(
                "tid-{i:06}-{:016x}{:016x}{:016x}{:016x}",
                next_u64(),
                next_u64(),
                next_u64(),
                next_u64()
            )
        })
        .collect();
    let sources: Vec<String> = (0..n_rows)
        .map(|i| format!("{{\"service\":\"{}\",\"trace_id\":\"{}\"}}", svcs[i], tids[i]))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ts)),
            Arc::new(StringArray::from(svcs.clone())),
            Arc::new(StringArray::from(tids.clone())),
        ],
    )
    .unwrap();

    let mut dw =
        crate::v4::VixV4Writer::new(&schema, crate::v4::VixV4WriteOptions::default(), false)
            .unwrap();
    dw.push_batch(batch.clone(), sources.clone(), None).unwrap();
    let fin = dw.finish().unwrap();
    let data_bytes = Bytes::from(fin.output.to_bytes().unwrap());

    let mut idx_opts = crate::VixWriterOptions::default();
    idx_opts.docs_passthrough = true;
    idx_opts.vxi_v2 = true;
    idx_opts.sidecar_meta_fb = true;
    let mut iw = crate::VixWriter::new(&schema, idx_opts, false);
    iw.push_batch_with_source_index_only(&batch, &StringArray::from(sources), None)
        .unwrap();
    iw.set_data_footer(fin.footer_payload);
    iw.set_data_object_bytes(data_bytes.len() as u64);
    let (idx_raw, _) = iw.finish_index_sidecar(n_rows as u64).unwrap();
    let idx_bytes = Bytes::from(idx_raw);
    assert!(
        idx_bytes.len() > 160 * 1024,
        "fixture sidecar should exceed 160 KiB to exercise straddling tail (got {} B)",
        idx_bytes.len()
    );

    let needle_query = crate::VixQuery::Exact {
        field: "trace_id".to_string(),
        token: tids[1_234].as_bytes().to_vec(),
    };

    // (A) Straddling eager tail (half the sidecar): partial `TailRangeSource` must be dropped
    //     immediately inside `VxiV2Reader::from_container_blobs`, keeping `memory_size()` lean.
    let half_tail = (idx_bytes.len() / 2) as u64;
    let data_src_a = CountingSource::new(data_bytes.clone());
    let idx_src_a = CountingSource::new(idx_bytes.clone());
    let mut rdr_a = crate::VixReader::open_ranged_with_index_mode(
        Arc::clone(&data_src_a) as Arc<dyn VixRangeSource>,
        Some(Arc::clone(&idx_src_a) as Arc<dyn VixRangeSource>),
        half_tail,
        true,
    )
    .unwrap();
    let v2_a = rdr_a.vxi_v2().expect("vxi_v2 active");
    assert!(v2_a.field_id("trace_id").is_some(), "shared FieldTable must resolve fields");
    assert!(v2_a.field_id("nonexistent").is_none());
    // Exact point query works after dropping partial straddling tail:
    let bm_a = rdr_a.eval(&needle_query).unwrap();
    assert_eq!(bm_a.count_set_bits(), 1);
    assert!(bm_a.value(1_234));
    let mem_a_before_demote = rdr_a.memory_size();
    let released_a = rdr_a.demote();
    assert_eq!(
        mem_a_before_demote - rdr_a.memory_size(),
        released_a,
        "straddling reader demote accounting must be exact"
    );
    let mem_a_demoted = rdr_a.memory_size();

    // (B) Whole-sidecar eager tail (small file landed fully in 768 KiB+ tail):
    //     hot reads pay 0 extra index fetches; `memory_size()` accounts for retained tails;
    //     `demote()` releases all tail copies with exact accounting; post-demote queries still work.
    let full_tail = (idx_bytes.len() + 65_536) as u64;
    let data_src_b = CountingSource::new(data_bytes);
    let idx_src_b = CountingSource::new(idx_bytes.clone());
    let mut rdr_b = crate::VixReader::open_ranged_with_index_mode(
        Arc::clone(&data_src_b) as Arc<dyn VixRangeSource>,
        Some(Arc::clone(&idx_src_b) as Arc<dyn VixRangeSource>),
        full_tail,
        true,
    )
    .unwrap();
    let fetches_after_open = idx_src_b.fetches();
    assert_eq!(fetches_after_open, 1, "whole-sidecar eager tail opens in 1 RTT");
    let mem_b_hot_open = rdr_b.memory_size();
    assert!(
        mem_b_hot_open > mem_a_demoted + 64 * 1024,
        "full-in-tail v2 blobs must be accounted in memory_size(): hot={mem_b_hot_open}, demoted_ref={mem_a_demoted}"
    );

    // Hot query hits retained full-blob tail with 0 extra index fetches:
    let bm_b_hot = rdr_b.eval(&needle_query).unwrap();
    assert_eq!(bm_b_hot.count_set_bits(), 1);
    assert!(bm_b_hot.value(1_234));
    assert_eq!(
        idx_src_b.fetches(),
        fetches_after_open,
        "hot full-in-tail v2 query must pay 0 extra index fetches"
    );

    // Demote releases BOTH block caches AND the full-in-tail BlobRegion copies!
    let mem_b_before_demote = rdr_b.memory_size();
    let released_b = rdr_b.demote();
    let mem_b_after_demote = rdr_b.memory_size();
    assert_eq!(
        mem_b_before_demote - mem_b_after_demote,
        released_b,
        "full-in-tail demote must subtract the exact released bytes"
    );
    assert!(
        released_b > 64 * 1024,
        "demote must release the retained v2 tail blobs (released={released_b})"
    );
    assert_eq!(
        mem_b_after_demote, mem_a_demoted,
        "both readers must converge to the exact same demoted metadata size"
    );

    // Querying after demote transparently falls back to raw ranged source and returns exact rows:
    let bm_b_cold = rdr_b.eval(&needle_query).unwrap();
    assert_eq!(bm_b_cold.count_set_bits(), 1);
    assert!(bm_b_cold.value(1_234));
    assert!(
        idx_src_b.fetches() > fetches_after_open,
        "post-demote query must fetch released v2 data blobs on demand"
    );
}
