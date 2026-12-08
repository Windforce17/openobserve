use std::{
    fs::File,
    io::{BufRead, BufReader},
    sync::atomic::{AtomicUsize, Ordering},
    time::Instant,
};

use bitpacking::{BitPacker, BitPacker4x};
use memchr::memmem;
use zstd::bulk::{Compressor, Decompressor};

fn pack_block(rows: &[&[u8]]) -> Vec<u8> {
    let n = rows.len();
    let total_payload: usize = rows.iter().map(|r| r.len()).sum();
    let mut out = Vec::with_capacity((n + 1) * 4 + total_payload);
    let mut off = 0u32;
    out.extend_from_slice(&off.to_le_bytes());
    for r in rows {
        off += r.len() as u32;
        out.extend_from_slice(&off.to_le_bytes());
    }
    for r in rows {
        out.extend_from_slice(r);
    }
    out
}

fn bench_source_variant(
    name: &str,
    rows: &[Vec<u8>],
    block_rows: usize,
    level: i32,
    use_dict: bool,
    raw_mode: bool,
    threads: usize,
) {
    let row_refs: Vec<&[u8]> = rows.iter().map(|r| r.as_slice()).collect();
    let chunks: Vec<Vec<u8>> = row_refs.chunks(block_rows).map(pack_block).collect();
    let raw_bytes: usize = chunks.iter().map(|c| c.len()).sum();

    let dict_bytes: Option<Vec<u8>> = if use_dict && !raw_mode {
        let step = (rows.len() / 400).max(1);
        let samples: Vec<&[u8]> = rows.iter().step_by(step).take(400).map(|r| r.as_slice()).collect();
        Some(zstd::dict::from_samples(&samples, 65536).expect("dict train"))
    } else {
        None
    };

    // Parallel compress
    let t_enc = Instant::now();
    let per_t = chunks.len().div_ceil(threads);
    let mut compressed: Vec<(Vec<u8>, usize)> = Vec::with_capacity(chunks.len());
    std::thread::scope(|s| {
        let mut handles = Vec::new();
        for slice in chunks.chunks(per_t) {
            let dict_ref = dict_bytes.as_deref();
            handles.push(s.spawn(move || {
                let mut out = Vec::with_capacity(slice.len());
                let mut comp = if raw_mode {
                    None
                } else if let Some(d) = dict_ref {
                    Some(Compressor::with_dictionary(level, d).expect("comp dict"))
                } else {
                    Some(Compressor::new(level).expect("comp"))
                };
                for chunk in slice {
                    if let Some(c) = comp.as_mut() {
                        out.push((c.compress(chunk).expect("compress"), chunk.len()));
                    } else {
                        out.push((chunk.clone(), chunk.len()));
                    }
                }
                out
            }));
        }
        for h in handles {
            compressed.extend(h.join().unwrap());
        }
    });
    let enc_s = t_enc.elapsed().as_secs_f64();
    let comp_bytes: usize = compressed.iter().map(|(c, _)| c.len()).sum::<usize>()
        + dict_bytes.as_ref().map_or(0, |d| d.len());
    let ratio = raw_bytes as f64 / comp_bytes as f64;
    let avg_blk_kb = (comp_bytes as f64 / compressed.len() as f64) / 1024.0;

    // 1-thread full decompress
    let t_1 = Instant::now();
    let mut checksum = 0usize;
    {
        let mut dec = if let Some(ref d) = dict_bytes {
            Decompressor::with_dictionary(d).expect("dec dict")
        } else {
            Decompressor::new().expect("dec")
        };
        let mut scratch = Vec::with_capacity(chunks[0].len() + 65536);
        for (c, raw_len) in &compressed {
            if raw_mode {
                checksum += c.len();
            } else {
                scratch.clear();
                scratch.reserve(*raw_len);
                dec.decompress_to_buffer(c, &mut scratch).expect("decomp");
                checksum += scratch.len();
            }
        }
    }
    let dt_1 = t_1.elapsed().as_secs_f64();
    let raw_mb_s_1 = (raw_bytes as f64 / 1e6) / dt_1;
    let comp_mb_s_1 = (comp_bytes as f64 / 1e6) / dt_1;

    // N-thread parallel decompress + memmem SIMD scan
    let hits = AtomicUsize::new(0);
    let t_par = Instant::now();
    let per_t = compressed.len().div_ceil(threads);
    std::thread::scope(|s| {
        for slice in compressed.chunks(per_t) {
            let dict_ref = dict_bytes.as_deref();
            let hits_ref = &hits;
            let cap = chunks[0].len() + 65536;
            s.spawn(move || {
                let finder = memmem::Finder::new(b"RARE_NEEDLE_XYZ_");
                let mut dec = if let Some(d) = dict_ref {
                    Decompressor::with_dictionary(d).expect("dec dict")
                } else {
                    Decompressor::new().expect("dec")
                };
                let mut scratch = Vec::with_capacity(cap);
                let mut local_hits = 0usize;
                for (c, raw_len) in slice {
                    let buf: &[u8] = if raw_mode {
                        c.as_slice()
                    } else {
                        scratch.clear();
                        scratch.reserve(*raw_len);
                        dec.decompress_to_buffer(c, &mut scratch).expect("decomp");
                        scratch.as_slice()
                    };
                    if finder.find(buf).is_some() {
                        local_hits += 1;
                    }
                }
                hits_ref.fetch_add(local_hits, Ordering::Relaxed);
            });
        }
    });
    let dt_par = t_par.elapsed().as_secs_f64();
    let raw_mb_s_par = (raw_bytes as f64 / 1e6) / dt_par;
    let comp_mb_s_par = (comp_bytes as f64 / 1e6) / dt_par;

    // 100 scattered random point reads (1-thread CPU)
    let stride = rows.len() / 100;
    let t_pt = Instant::now();
    let mut pt_bytes = 0usize;
    let mut pt_comp_read = 0usize;
    {
        let mut dec = if let Some(ref d) = dict_bytes {
            Decompressor::with_dictionary(d).expect("dec dict")
        } else {
            Decompressor::new().expect("dec")
        };
        let mut scratch = Vec::with_capacity(chunks[0].len() + 65536);
        for k in 0..100 {
            let row_idx = k * stride + (k * 7 % stride);
            let blk = row_idx / block_rows;
            let in_blk = row_idx % block_rows;
            let (c, raw_len) = &compressed[blk];
            pt_comp_read += c.len();
            let buf: &[u8] = if raw_mode {
                c.as_slice()
            } else {
                scratch.clear();
                scratch.reserve(*raw_len);
                dec.decompress_to_buffer(c, &mut scratch).expect("decomp");
                scratch.as_slice()
            };
            let n_in_blk = if blk + 1 == chunks.len() && rows.len() % block_rows != 0 {
                rows.len() % block_rows
            } else {
                block_rows
            };
            let dir_end = (n_in_blk + 1) * 4;
            let s = u32::from_le_bytes(buf[in_blk * 4..(in_blk + 1) * 4].try_into().unwrap()) as usize;
            let e = u32::from_le_bytes(buf[(in_blk + 1) * 4..(in_blk + 2) * 4].try_into().unwrap()) as usize;
            pt_bytes += buf[dir_end + s..dir_end + e].len();
        }
    }
    let pt_ms = t_pt.elapsed().as_secs_f64() * 1000.0;

    std::hint::black_box((checksum, pt_bytes));
    println!(
        "{name:24} | blk={block_rows:4} | comp={:6.2}MiB ({ratio:5.2}x) avg={avg_blk_kb:6.1}KiB | enc={:5.0}MB/s | 1T={raw_mb_s_1:5.0}MB/s ({comp_mb_s_1:4.0}cMB/s) | {threads}T+SIMD={raw_mb_s_par:6.0}MB/s ({comp_mb_s_par:5.0}cMB/s, h={:3}) | 100pt={pt_ms:6.2}ms ({:5.1}KB/pt)",
        comp_bytes as f64 / 1048576.0,
        (raw_bytes as f64 / 1e6) / enc_s,
        hits.load(Ordering::Relaxed),
        pt_comp_read as f64 / 100.0 / 1024.0,
    );
}

fn bench_numeric(threads: usize) {
    let n = 4_194_304usize; // 512 pages of 8192 = 32 MiB raw i64
    let mut ts = Vec::with_capacity(n);
    let mut cur = 1796085600_000_000i64;
    for i in 0..n {
        cur += 3500 + ((i * 2654435761) & 2047) as i64;
        ts.push(cur);
    }
    let raw_ts_bytes = n * 8;
    let thresh = ts[n / 2];

    // 1. Plain i64
    let t0 = Instant::now();
    let cnt = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for slice in ts.chunks(n.div_ceil(threads)) {
            let cnt_ref = &cnt;
            s.spawn(move || {
                let c = slice.iter().filter(|&&v| v >= thresh).count();
                cnt_ref.fetch_add(c, Ordering::Relaxed);
            });
        }
    });
    let plain_ms = t0.elapsed().as_secs_f64() * 1000.0;

    // 2. Delta + BitPacker4x
    let packer = BitPacker4x::new();
    let pages: Vec<(i64, Vec<(u8, Vec<u8>)>)> = ts
        .chunks(8192)
        .map(|page| {
            let base = page[0];
            let mut prev = base;
            let mut blks = Vec::with_capacity(64);
            let mut deltas = [0u32; 128];
            for chunk in page.chunks_exact(128) {
                for (d, &v) in deltas.iter_mut().zip(chunk) {
                    *d = (v - prev) as u32;
                    prev = v;
                }
                let bw = packer.num_bits(&deltas);
                let mut packed = vec![0u8; (bw as usize) * 128 / 8];
                if bw > 0 {
                    packer.compress(&deltas, &mut packed, bw);
                }
                blks.push((bw, packed));
            }
            (base, blks)
        })
        .collect();
    let bp_bytes: usize = pages.iter().map(|(_, b)| 8 + b.iter().map(|(_, p)| 1 + p.len()).sum::<usize>()).sum();
    let t1 = Instant::now();
    let cnt_bp = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for slice in pages.chunks(pages.len().div_ceil(threads)) {
            let cnt_ref = &cnt_bp;
            s.spawn(move || {
                let packer = BitPacker4x::new();
                let mut deltas = [0u32; 128];
                let mut c = 0usize;
                for (base, blks) in slice {
                    let mut cur = *base;
                    for (bw, packed) in blks {
                        if *bw == 0 {
                            deltas.fill(0);
                        } else {
                            packer.decompress(packed, &mut deltas, *bw);
                        }
                        for &d in &deltas {
                            cur += d as i64;
                            if cur >= thresh {
                                c += 1;
                            }
                        }
                    }
                }
                cnt_ref.fetch_add(c, Ordering::Relaxed);
            });
        }
    });
    let bp_ms = t1.elapsed().as_secs_f64() * 1000.0;

    // 3. Zstd-1 on 8192-row raw i64
    let z1_pages: Vec<Vec<u8>> = ts
        .chunks(8192)
        .map(|page| {
            let bytes = unsafe { std::slice::from_raw_parts(page.as_ptr() as *const u8, page.len() * 8) };
            zstd::bulk::compress(bytes, 1).unwrap()
        })
        .collect();
    let z1_bytes: usize = z1_pages.iter().map(|p| p.len()).sum();
    let t2 = Instant::now();
    let cnt_z1 = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for slice in z1_pages.chunks(z1_pages.len().div_ceil(threads)) {
            let cnt_ref = &cnt_z1;
            s.spawn(move || {
                let mut dec = Decompressor::new().unwrap();
                let mut scratch = Vec::with_capacity(8192 * 8);
                let mut c = 0usize;
                for p in slice {
                    scratch.clear();
                    scratch.reserve(8192 * 8);
                    dec.decompress_to_buffer(p, &mut scratch).unwrap();
                    let vals = unsafe { std::slice::from_raw_parts(scratch.as_ptr() as *const i64, 8192) };
                    c += vals.iter().filter(|&&v| v >= thresh).count();
                }
                cnt_ref.fetch_add(c, Ordering::Relaxed);
            });
        }
    });
    let z1_ms = t2.elapsed().as_secs_f64() * 1000.0;

    assert_eq!(cnt.load(Ordering::Relaxed), cnt_bp.load(Ordering::Relaxed));
    assert_eq!(cnt.load(Ordering::Relaxed), cnt_z1.load(Ordering::Relaxed));
    println!("\n=== Numeric 4.2M i64 timestamps (32.0 MiB raw, {threads}-core parallel decode+filter) ===");
    println!("Plain i64          | size={:5.2}MiB (1.00x) | {threads}T={:5.2}ms ({:7.0} MB/s raw)", raw_ts_bytes as f64 / 1048576.0, plain_ms, (raw_ts_bytes as f64 / 1e6) / (plain_ms / 1000.0));
    println!("Delta+BitPacker4x  | size={:5.2}MiB ({:4.2}x) | {threads}T={:5.2}ms ({:7.0} MB/s raw)", bp_bytes as f64 / 1048576.0, raw_ts_bytes as f64 / bp_bytes as f64, bp_ms, (raw_ts_bytes as f64 / 1e6) / (bp_ms / 1000.0));
    println!("Zstd-1 raw i64     | size={:5.2}MiB ({:4.2}x) | {threads}T={:5.2}ms ({:7.0} MB/s raw)", z1_bytes as f64 / 1048576.0, raw_ts_bytes as f64 / z1_bytes as f64, z1_ms, (raw_ts_bytes as f64 / 1e6) / (z1_ms / 1000.0));
}

fn main() {
    let path = std::env::args().nth(1).unwrap_or_else(|| "/tmp/v4-bench-data/apisix_163k.ndjson".into());
    let f = File::open(&path).expect("open ndjson");
    let rows: Vec<Vec<u8>> = BufReader::new(f)
        .lines()
        .map(|l| l.unwrap().into_bytes())
        .collect();
    let threads = std::thread::available_parallelism().map_or(4, usize::from);
    let total_raw: usize = rows.iter().map(|r| r.len()).sum();
    println!("Loaded {} rows ({:.1} MiB) on {} threads\n", rows.len(), total_raw as f64 / 1048576.0, threads);

    bench_source_variant("v3-baseline zstd-3", &rows, 8192, 3, false, false, threads);
    bench_source_variant("zstd-1 @ 8192", &rows, 8192, 1, false, false, threads);
    bench_source_variant("zstd-1 @ 1024", &rows, 1024, 1, false, false, threads);
    bench_source_variant("zstd-1 @ 256", &rows, 256, 1, false, false, threads);
    bench_source_variant("zstd-1 @ 128", &rows, 128, 1, false, false, threads);
    bench_source_variant("zstd-1 @ 64", &rows, 64, 1, false, false, threads);
    bench_source_variant("zstd-1+dict64k @ 256", &rows, 256, 1, true, false, threads);
    bench_source_variant("zstd-1+dict64k @ 128", &rows, 128, 1, true, false, threads);
    bench_source_variant("zstd-1+dict64k @ 64", &rows, 64, 1, true, false, threads);
    bench_source_variant("zstd-1+dict64k @ 32", &rows, 32, 1, true, false, threads);
    bench_source_variant("zstd--1 (fast) @ 128", &rows, 128, -1, false, false, threads);
    bench_source_variant("zstd--3 (fast) @ 128", &rows, 128, -3, false, false, threads);
    bench_source_variant("raw uncompressed @ 64", &rows, 64, 0, false, true, threads);

    bench_numeric(threads);
}
