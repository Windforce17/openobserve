// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Real-data head-to-head benchmark: `.vxi` v1 (`layout_gen = 2`, Vortex `terms`,
//! uncompressed `dict_blocks`, skipless `plist`) vs `.vxi` v2 (`layout_gen = 3`,
//! zero-Vortex `terms_v2` with 8B tagged slots + `BitPacker4x` `doc_count`, zstd-1
//! `dict_blocks_v2` with in-block restart binary search, `plist_v2` with 4,096-doc
//! skip tables + complement + chunked bitset, and 0-plist `doc_count` bail-out).
//!
//! Run against real downloaded dev S3 pairs in `/tmp/vxi-v2-bench/`:
//!   cargo run --profile release-prod -p vortex_index --example vxi_v1_vs_v2_bench

use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use vortex_index::{
    ContainsEvalOutcome, VixQuery, VixRangeSource, VixReader, VxiV2Reader, convert_vxi_v1_to_v2,
};

struct MeasuredRangeSource {
    data: Bytes,
    fetches: AtomicUsize,
    bytes: AtomicUsize,
    rtt_ms: u64,
}

impl MeasuredRangeSource {
    fn new(data: Bytes, rtt_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            data,
            fetches: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            rtt_ms,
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

impl VixRangeSource for MeasuredRangeSource {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }

    fn fetch(&self, range: std::ops::Range<u64>) -> BoxFuture<'static, anyhow::Result<Bytes>> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        self.bytes
            .fetch_add((range.end - range.start) as usize, Ordering::Relaxed);
        let slice = self.data.slice(range.start as usize..range.end as usize);
        let rtt = self.rtt_ms;
        if rtt > 0 {
            std::thread::sleep(Duration::from_millis(rtt));
        }
        futures::future::ready(Ok(slice)).boxed()
    }

    fn fetch_many_sparse(
        &self,
        ranges: Vec<std::ops::Range<u64>>,
        max_gap: u64,
    ) -> BoxFuture<'static, anyhow::Result<Vec<Bytes>>> {
        // Count realistic coalesced IO calls (one wave = 1 parallel RTT) and physical bytes!
        self.fetches.fetch_add(1, Ordering::Relaxed);
        let mut sorted: Vec<(usize, std::ops::Range<u64>)> =
            ranges.iter().cloned().enumerate().collect();
        sorted.sort_by_key(|(_, r)| r.start);
        let mut physical = 0u64;
        let mut cur: Option<std::ops::Range<u64>> = None;
        for (_, r) in &sorted {
            if r.start >= r.end {
                continue;
            }
            match cur.as_mut() {
                Some(c) if r.start <= c.end.saturating_add(max_gap) => c.end = c.end.max(r.end),
                Some(c) => {
                    physical += c.end - c.start;
                    *c = r.clone();
                }
                None => cur = Some(r.clone()),
            }
        }
        if let Some(c) = cur {
            physical += c.end - c.start;
        }
        self.bytes.fetch_add(physical as usize, Ordering::Relaxed);

        let out: Vec<Bytes> = ranges
            .into_iter()
            .map(|r| {
                if r.start < r.end {
                    self.data.slice(r.start as usize..r.end as usize)
                } else {
                    Bytes::new()
                }
            })
            .collect();
        let rtt = self.rtt_ms;
        if rtt > 0 {
            std::thread::sleep(Duration::from_millis(rtt));
        }
        futures::future::ready(Ok(out)).boxed()
    }
}

fn eval_v1_ids(r: &VixReader, q: &VixQuery) -> Vec<u32> {
    let bm = r.eval(q).unwrap();
    bm.set_indices().map(|i| i as u32).collect()
}

fn bench_dataset(name: &str, vix_path: &str, vxi_path: &str) {
    if !Path::new(vix_path).exists() || !Path::new(vxi_path).exists() {
        println!("Skipping {name}: missing {vix_path} or {vxi_path}");
        return;
    }
    println!("\n======================================================================");
    println!("DATASET: {name}");
    println!("======================================================================");

    let vix_bytes = Bytes::from(std::fs::read(vix_path).unwrap());
    let vxi_v1_bytes = Bytes::from(std::fs::read(vxi_path).unwrap());
    let v1_mem = VixReader::open_with_index(vix_bytes.clone(), Some(vxi_v1_bytes.clone())).unwrap();
    let row_count = v1_mem.row_count();
    let term_count = v1_mem.term_count();
    println!(
        "v1 loaded: rows={row_count}, terms={term_count}, vxi_v1={:.2} MB",
        vxi_v1_bytes.len() as f64 / 1e6
    );

    // 1. Convert v1 -> v2 and compare exact sizes!
    let t_conv = Instant::now();
    let fin = convert_vxi_v1_to_v2(&v1_mem, vxi_v1_bytes.clone()).unwrap();
    let conv_ms = t_conv.elapsed().as_secs_f64() * 1000.0;
    let vxi_v2_bytes = Bytes::from(fin.sidecar_bytes);
    let shrink_pct = (1.0 - (vxi_v2_bytes.len() as f64 / vxi_v1_bytes.len() as f64)) * 100.0;
    println!(
        "v2 built in {conv_ms:.1} ms: vxi_v2={:.2} MB ({shrink_pct:+.1}% vs v1 {:.2} MB)",
        vxi_v2_bytes.len() as f64 / 1e6,
        vxi_v1_bytes.len() as f64 / 1e6
    );
    println!(
        "  v2 blob breakdown: plist_v2={:.2} MB | dict_blocks_v2={:.2} MB | terms_v2={:.2} MB | bloom={:.2} MB | dict_v3={:.2} MB",
        fin.plist_bytes as f64 / 1e6,
        fin.dict_blocks_bytes as f64 / 1e6,
        fin.terms_bytes as f64 / 1e6,
        fin.bloom_bytes as f64 / 1e6,
        fin.dict_index_bytes as f64 / 1e6,
    );

    // Sample real representative terms from this dataset:
    // - high_freq: > 50% rows (for complement test)
    // - med_freq:  5%..40% rows
    // - rare_freq: 20..500 rows
    // - single_doc: 20 distinct doc_count==1 high-card terms (for 8B slot point lookups)
    let mut fid_to_name = std::collections::HashMap::new();
    for (fid, fname) in v1_mem.term_fields() {
        fid_to_name.insert(fid, fname.to_string());
    }
    let mut all_fid_to_name = fid_to_name.clone();
    for fname in v1_mem.fts_fields() {
        if let Some(fid) = v1_mem.field_id(fname) {
            all_fid_to_name.insert(fid, fname.to_string());
        }
    }
    let mut high_term: Option<(String, Vec<u8>, u64)> = None;
    let mut high_80_term: Option<(String, Vec<u8>, u64)> = None;
    let mut med_term: Option<(String, Vec<u8>, u64)> = None;
    let mut rare_term: Option<(String, Vec<u8>, u64)> = None;
    let mut single_terms: Vec<(String, Vec<u8>)> = Vec::new();
    let mut dict_walk_field: Option<String> = None;
    let mut fts_heavy: Option<(String, Vec<u8>, u64)> = None;
    let mut term_count_per_fid: std::collections::HashMap<u16, usize> =
        std::collections::HashMap::new();

    v1_mem
        .for_each_term(&mut |key, dc, _ids| {
            if key.len() <= 2 {
                return Ok(());
            }
            let fid = u16::from_be_bytes([key[0], key[1]]);
            let tok = &key[2..];
            if tok == [0x00, 0xFF, 0xFF] || tok.first() == Some(&0x01) {
                return Ok(());
            }
            *term_count_per_fid.entry(fid).or_default() += 1;
            if !fid_to_name.contains_key(&fid) {
                if let Some(fname) = all_fid_to_name.get(&fid)
                    && tok.len() >= 4
                    && dc * 4 >= row_count
                    && fts_heavy.as_ref().is_none_or(|x| dc > x.2)
                {
                    fts_heavy = Some((fname.clone(), tok.to_vec(), dc));
                }
                return Ok(());
            }
            let fname = &fid_to_name[&fid];
            if dc * 2 > row_count && dc < row_count {
                if high_term.as_ref().is_none_or(|x| dc > x.2) {
                    high_term = Some((fname.clone(), tok.to_vec(), dc));
                }
                if dc * 100 < row_count * 98
                    && tok.len() >= 3
                    && high_80_term.as_ref().is_none_or(|x| dc > x.2)
                {
                    high_80_term = Some((fname.clone(), tok.to_vec(), dc));
                }
            } else if dc * 10 >= row_count && dc * 2 <= row_count {
                if med_term.is_none() {
                    med_term = Some((fname.clone(), tok.to_vec(), dc));
                }
            } else if (20..=500).contains(&dc) && rare_term.is_none() {
                rare_term = Some((fname.clone(), tok.to_vec(), dc));
            } else if dc == 1 && single_terms.len() < 20 && tok.len() >= 8 {
                if dict_walk_field.is_none() {
                    dict_walk_field = Some(fname.clone());
                }
                single_terms.push((fname.clone(), tok.to_vec()));
            }
            Ok(())
        })
        .unwrap();
    let high_for_contains = high_80_term.clone().or_else(|| fts_heavy.clone());
    let high_term = high_80_term.or(high_term);
    let widest_field: Option<(String, usize)> = term_count_per_fid
        .into_iter()
        .filter_map(|(fid, cnt)| all_fid_to_name.get(&fid).map(|n| (n.clone(), cnt)))
        .max_by_key(|x| x.1);
    let wide_needle: &[u8] = if name.starts_with("k8s") {
        b"http"
    } else if name.starts_with("traces") {
        b"select"
    } else {
        b"10.20."
    };
    let wide_target_field: Option<(String, usize)> = if name.starts_with("k8s")
        && all_fid_to_name.values().any(|f| f == "body")
    {
        Some(("body".to_string(), 0))
    } else {
        widest_field
    };

    println!(
        "  Sampled terms: high={:?} | med={:?} | rare={:?} | singles={}",
        high_term.as_ref().map(|(f, t, c)| (f, String::from_utf8_lossy(t).into_owned(), c)),
        med_term.as_ref().map(|(f, t, c)| (f, String::from_utf8_lossy(t).into_owned(), c)),
        rare_term.as_ref().map(|(f, t, c)| (f, String::from_utf8_lossy(t).into_owned(), c)),
        single_terms.len(),
    );

    // Helper: open fresh ranged v1 & v2 readers (with simulated 0ms local NVMe/RAM and 40ms S3 cold RTT)
    for &rtt_ms in &[0u64, 40u64] {
        let mode = if rtt_ms == 0 {
            "LOCAL / 0ms RTT (CPU + exact IO bytes)"
        } else {
            "COLD S3 SIM (40ms RTT)"
        };
        println!("\n--- Mode: {mode} ---");

        // Q1: Fresh Open + 1 Cold Single-Doc Point Lookup (`doc_count == 1`)
        if let Some((f, tok)) = single_terms.first() {
            let s1_data = MeasuredRangeSource::new(vix_bytes.clone(), rtt_ms);
            let s1_idx = MeasuredRangeSource::new(vxi_v1_bytes.clone(), rtt_ms);
            let t0 = Instant::now();
            let r1 = VixReader::open_ranged_with_index_sidecar_first(
                Arc::clone(&s1_data) as Arc<dyn VixRangeSource>,
                Some(Arc::clone(&s1_idx) as Arc<dyn VixRangeSource>),
                true,
            )
            .unwrap();
            let q = VixQuery::Exact {
                field: f.clone(),
                token: tok.clone(),
            };
            let ids1 = eval_v1_ids(&r1, &q);
            let d1 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f1, b1) = s1_idx.stats();

            let s2_idx = MeasuredRangeSource::new(vxi_v2_bytes.clone(), rtt_ms);
            let t0 = Instant::now();
            let r2 = VxiV2Reader::open_ranged(Arc::clone(&s2_idx) as Arc<dyn VixRangeSource>)
                .unwrap();
            let ord = r2.lookup_exact(f, tok).unwrap().unwrap();
            let ids2 = r2.read_postings_for_ordinal(ord).unwrap();
            let d2 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f2, b2) = s2_idx.stats();

            assert_eq!(ids1, ids2, "Q1 exact mismatch!");
            println!(
                "  Q1 Cold Open + Single-Doc Point ({f}):\n    v1: {d1:7.2} ms | fetches={f1:3} | read={:7.1} KiB\n    v2: {d2:7.2} ms | fetches={f2:3} | read={:7.1} KiB  -> {:.2}x faster, {:.1}x less IO",
                b1 as f64 / 1024.0,
                b2 as f64 / 1024.0,
                d1 / d2.max(0.001),
                b1 as f64 / b2.max(1) as f64,
            );
        }

        // Warmed-open ranged readers (for post-open query latency comparison)
        let s1_data = MeasuredRangeSource::new(vix_bytes.clone(), rtt_ms);
        let s1_idx = MeasuredRangeSource::new(vxi_v1_bytes.clone(), rtt_ms);
        let r1 = VixReader::open_ranged_with_index_sidecar_first(
            Arc::clone(&s1_data) as Arc<dyn VixRangeSource>,
            Some(Arc::clone(&s1_idx) as Arc<dyn VixRangeSource>),
            true,
        )
        .unwrap();
        let s2_idx = MeasuredRangeSource::new(vxi_v2_bytes.clone(), rtt_ms);
        let r2 = VxiV2Reader::open_ranged(Arc::clone(&s2_idx) as Arc<dyn VixRangeSource>).unwrap();

        // Q2: 20 High-Card Point Lookups (doc_count == 1)
        if single_terms.len() >= 10 && rtt_ms == 0 {
            s1_idx.reset();
            let t0 = Instant::now();
            let mut sum1 = 0usize;
            for (f, tok) in &single_terms {
                let ids = eval_v1_ids(
                    &r1,
                    &VixQuery::Exact {
                        field: f.clone(),
                        token: tok.clone(),
                    },
                );
                sum1 += ids.len();
            }
            let d1 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f1, b1) = s1_idx.stats();

            s2_idx.reset();
            let t0 = Instant::now();
            let mut sum2 = 0usize;
            for (f, tok) in &single_terms {
                let ord = r2.lookup_exact(f, tok).unwrap().unwrap();
                sum2 += r2.read_postings_for_ordinal(ord).unwrap().len();
            }
            let d2 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f2, b2) = s2_idx.stats();
            assert_eq!(sum1, sum2);
            println!(
                "  Q2 {}x High-Card Point Lookups (doc_count=1):\n    v1: {d1:7.2} ms | fetches={f1:3} | read={:7.1} KiB\n    v2: {d2:7.2} ms | fetches={f2:3} | read={:7.1} KiB  -> {:.2}x faster, {:.1}x less IO",
                single_terms.len(),
                b1 as f64 / 1024.0,
                b2 as f64 / 1024.0,
                d1 / d2.max(0.001),
                b1 as f64 / b2.max(1) as f64,
            );
        }

        // Q3: High-Freq (>50% Complement!) AND Rare (20..500 docs)
        if let (Some((hf_f, hf_t, hf_dc)), Some((rf_f, rf_t, rf_dc))) = (&high_term, &rare_term) {
            s1_idx.reset();
            let q = VixQuery::And(vec![
                VixQuery::Exact {
                    field: hf_f.clone(),
                    token: hf_t.clone(),
                },
                VixQuery::Exact {
                    field: rf_f.clone(),
                    token: rf_t.clone(),
                },
            ]);
            let t0 = Instant::now();
            let ids1 = eval_v1_ids(&r1, &q);
            let d1 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f1, b1) = s1_idx.stats();

            r2.clear_caches();
            s2_idx.reset();
            let t0 = Instant::now();
            let ids2 = r2
                .intersect_exact_terms(&[(hf_f.as_str(), hf_t.as_slice()), (rf_f.as_str(), rf_t.as_slice())], None)
                .unwrap();
            let d2 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f2, b2) = s2_idx.stats();

            assert_eq!(ids1, ids2, "Q3 AND mismatch!");
            println!(
                "  Q3 High-Freq ({hf_dc} docs, {:.1}%) AND Rare ({rf_dc} docs) -> {} hits:\n    v1: {d1:7.2} ms | fetches={f1:3} | read={:7.1} KiB\n    v2: {d2:7.2} ms | fetches={f2:3} | read={:7.1} KiB  -> {:.2}x faster, {:.1}x less IO",
                100.0 * (*hf_dc as f64) / (row_count as f64),
                ids1.len(),
                b1 as f64 / 1024.0,
                b2 as f64 / 1024.0,
                d1 / d2.max(0.001),
                b1 as f64 / b2.max(1) as f64,
            );
        }

        // Q4: High-Freq AND Med-Freq WITH LIMIT 50 early-stop!
        if let (Some((hf_f, hf_t, hf_dc)), Some((mf_f, mf_t, mf_dc))) = (&high_term, &med_term) {
            s1_idx.reset();
            let q = VixQuery::And(vec![
                VixQuery::Exact {
                    field: hf_f.clone(),
                    token: hf_t.clone(),
                },
                VixQuery::Exact {
                    field: mf_f.clone(),
                    token: mf_t.clone(),
                },
            ]);
            let t0 = Instant::now();
            let ids1: Vec<u32> = eval_v1_ids(&r1, &q).into_iter().take(50).collect();
            let d1 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f1, b1) = s1_idx.stats();

            r2.clear_caches();
            s2_idx.reset();
            let t0 = Instant::now();
            let ids2 = r2
                .intersect_exact_terms(
                    &[(hf_f.as_str(), hf_t.as_slice()), (mf_f.as_str(), mf_t.as_slice())],
                    Some(50),
                )
                .unwrap();
            let d2 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f2, b2) = s2_idx.stats();

            assert_eq!(ids1, ids2, "Q4 LIMIT 50 mismatch!");
            println!(
                "  Q4 High-Freq ({hf_dc}) AND Med-Freq ({mf_dc}) LIMIT 50:\n    v1: {d1:7.2} ms | fetches={f1:3} | read={:7.1} KiB\n    v2: {d2:7.2} ms | fetches={f2:3} | read={:7.1} KiB  -> {:.2}x faster, {:.1}x less IO",
                b1 as f64 / 1024.0,
                b2 as f64 / 1024.0,
                d1 / d2.max(0.001),
                b1 as f64 / b2.max(1) as f64,
            );
        }

        // Q5: High-Freq Contains (0-plist doc_count bail-out vs v1 full plist read!)
        if let Some((hf_f, hf_t, _)) = &high_for_contains
            && hf_t.len() >= 3
        {
            let needle = &hf_t[..hf_t.len().min(6)];
            s1_idx.reset();
            let q = VixQuery::Contains {
                field: Some(hf_f.clone()),
                needle: needle.to_vec(),
                case_insensitive: false,
            };
            let t0 = Instant::now();
            let bm1 = r1.eval(&q).unwrap();
            let cnt1 = bm1.count_set_bits();
            let d1 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f1, b1) = s1_idx.stats();

            r2.clear_caches();
            s2_idx.reset();
            let t0 = Instant::now();
            let outcome = r2
                .eval_contains_with_bail(hf_f, needle, false, 0.25, 0)
                .unwrap();
            let d2 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f2, b2) = s2_idx.stats();
            println!(
                "  Q5 High-Freq Contains ({hf_f} contains {:?}, hits={cnt1}) -> v2={outcome:?}:\n    v1: {d1:7.2} ms | fetches={f1:3} | read={:7.1} KiB\n    v2: {d2:7.2} ms | fetches={f2:3} | read={:7.1} KiB  -> {:.2}x faster, {:.1}x less IO",
                String::from_utf8_lossy(needle),
                b1 as f64 / 1024.0,
                b2 as f64 / 1024.0,
                d1 / d2.max(0.001),
                b1 as f64 / b2.max(1) as f64,
            );
        }

        // Q8: Broad FTS/Wide-Dict Contains (parallel SIMD dict walk + 0-plist doc_count bail-out)
        if let Some((wf, _)) = &wide_target_field {
            s1_idx.reset();
            let q = VixQuery::Contains {
                field: Some(wf.clone()),
                needle: wide_needle.to_vec(),
                case_insensitive: true,
            };
            let t0 = Instant::now();
            let bm1 = r1.eval(&q).unwrap();
            let cnt1 = bm1.count_set_bits();
            let d1 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f1, b1) = s1_idx.stats();

            r2.clear_caches();
            s2_idx.reset();
            let t0 = Instant::now();
            let outcome = r2
                .eval_contains_with_bail(wf, wide_needle, true, 0.25, 256)
                .unwrap();
            let d2 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f2, b2) = s2_idx.stats();
            let v2_desc = match &outcome {
                ContainsEvalOutcome::Empty => "Empty(0)".to_string(),
                ContainsEvalOutcome::BailedToDataScan {
                    matched_terms,
                    estimated_docs,
                } => format!("Bailed(terms={matched_terms}, est_docs={estimated_docs})"),
                ContainsEvalOutcome::Matched(ids) => format!("Exact({} docs)", ids.len()),
            };
            println!(
                "  Q8 Wide-Dict Contains ({wf} icontains {:?}, v1_hits={cnt1}) -> v2={v2_desc}:\n    v1: {d1:7.2} ms | fetches={f1:3} | read={:7.1} KiB\n    v2: {d2:7.2} ms | fetches={f2:3} | read={:7.1} KiB  -> {:.2}x faster, {:.1}x less IO",
                String::from_utf8_lossy(wide_needle),
                b1 as f64 / 1024.0,
                b2 as f64 / 1024.0,
                d1 / d2.max(0.001),
                b1 as f64 / b2.max(1) as f64,
            );
        }

        // Q7: Cold Point Lookup Miss (nonexistent high-card value)
        if let Some((f, _)) = single_terms.first() {
            let miss_tok = b"zzz_nonexistent_vxi_v2_probe_999999";
            let s1_data_m = MeasuredRangeSource::new(vix_bytes.clone(), rtt_ms);
            let s1_idx_m = MeasuredRangeSource::new(vxi_v1_bytes.clone(), rtt_ms);
            let t0 = Instant::now();
            let r1_m = VixReader::open_ranged_with_index_sidecar_first(
                Arc::clone(&s1_data_m) as Arc<dyn VixRangeSource>,
                Some(Arc::clone(&s1_idx_m) as Arc<dyn VixRangeSource>),
                true,
            )
            .unwrap();
            let ids1 = eval_v1_ids(
                &r1_m,
                &VixQuery::Exact {
                    field: f.clone(),
                    token: miss_tok.to_vec(),
                },
            );
            let d1 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f1, b1) = s1_idx_m.stats();

            let s2_idx_m = MeasuredRangeSource::new(vxi_v2_bytes.clone(), rtt_ms);
            let t0 = Instant::now();
            let r2_m = VxiV2Reader::open_ranged(Arc::clone(&s2_idx_m) as Arc<dyn VixRangeSource>)
                .unwrap();
            let ord2 = r2_m.lookup_exact(f, miss_tok).unwrap();
            let d2 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f2, b2) = s2_idx_m.stats();

            assert!(ids1.is_empty() && ord2.is_none());
            println!(
                "  Q7 Cold Open + Point Miss ({f}):\n    v1: {d1:7.2} ms | fetches={f1:3} | read={:7.1} KiB\n    v2: {d2:7.2} ms | fetches={f2:3} | read={:7.1} KiB  -> {:.2}x faster, {:.1}x less IO",
                b1 as f64 / 1024.0,
                b2 as f64 / 1024.0,
                d1 / d2.max(0.001),
                b1 as f64 / b2.max(1) as f64,
            );
        }

        // Q6: Rare Substring Dict Walk over high-card field (parallel zstd-1 dict_blocks vs v1)
        if let Some(ref f) = dict_walk_field
            && let Some((_, tok)) = single_terms.first()
            && rtt_ms == 0
        {
            let needle = &tok[..tok.len().min(8)];
            s1_idx.reset();
            let q = VixQuery::Contains {
                field: Some(f.clone()),
                needle: needle.to_vec(),
                case_insensitive: false,
            };
            let t0 = Instant::now();
            let ids1 = eval_v1_ids(&r1, &q);
            let d1 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f1, b1) = s1_idx.stats();

            r2.clear_caches();
            s2_idx.reset();
            let t0 = Instant::now();
            let outcome = r2
                .eval_contains_with_bail(f, needle, false, 0.25, 0)
                .unwrap();
            let d2 = t0.elapsed().as_secs_f64() * 1000.0;
            let (f2, b2) = s2_idx.stats();
            if let ContainsEvalOutcome::Matched(ids2) = outcome {
                assert_eq!(ids1, ids2, "Q6 rare dict walk mismatch!");
                println!(
                    "  Q6 Rare Dict Walk ({f} contains {:?}, {} hits):\n    v1: {d1:7.2} ms | fetches={f1:3} | read={:7.1} KiB\n    v2: {d2:7.2} ms | fetches={f2:3} | read={:7.1} KiB  -> {:.2}x faster, {:.1}x less IO",
                    String::from_utf8_lossy(needle),
                    ids1.len(),
                    b1 as f64 / 1024.0,
                    b2 as f64 / 1024.0,
                    d1 / d2.max(0.001),
                    b1 as f64 / b2.max(1) as f64,
                );
            }
        }
    }
}

fn main() {
    bench_dataset(
        "k8s_cluster_logs (4.42M rows, 500k terms, posting-heavy)",
        "/tmp/vxi-v2-bench/k8s_logs.vix",
        "/tmp/vxi-v2-bench/k8s_logs.vxi",
    );
    bench_dataset(
        "traces/default (1.49M rows, 2.65M terms, high-card dict-heavy)",
        "/tmp/vxi-v2-bench/traces.vix",
        "/tmp/vxi-v2-bench/traces.vxi",
    );
    bench_dataset(
        "apisix (wide-schema API gateway logs)",
        "/tmp/vxi-v2-bench/apisix.vix",
        "/tmp/vxi-v2-bench/apisix.vxi",
    );
}
