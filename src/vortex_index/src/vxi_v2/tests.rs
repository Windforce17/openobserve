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
