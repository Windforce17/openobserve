// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! What a row-id read of `_source` keeps alive, under a counting global
//! allocator.
//!
//! `cargo run -p vortex_index --release --example source_pin_probe`
//!
//! A core file is written in memory (`_timestamp`, `user_id`, `_source` of
//! about 1 KB per row) and read back through
//! [`VixDocs::scan_docs_selection_opts`] with a row selection, the call the
//! engine makes for the candidate rows of an index search. The emitted
//! batches are kept, as a `TopK` above the scan keeps the batches of rows
//! that are still in its heap. For every selection shape the probe prints the
//! bytes the batches reference, the bytes Arrow reports for them, and the
//! heap they actually keep alive.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};

use arrow::{
    array::{Array, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema},
};
use bytes::Bytes;
use vortex::scan::selection::Selection;
use vortex_index::{VixDocs, VixWriter, VixWriterOptions};

static LIVE: AtomicI64 = AtomicI64::new(0);
static PEAK: AtomicI64 = AtomicI64::new(0);

struct Counting;

impl Counting {
    fn bump(delta: i64) {
        let live = LIVE.fetch_add(delta, Ordering::Relaxed) + delta;
        PEAK.fetch_max(live, Ordering::Relaxed);
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            Self::bump(layout.size() as i64);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            Self::bump(layout.size() as i64);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        Self::bump(-(layout.size() as i64));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            Self::bump(new_size as i64 - layout.size() as i64);
        }
        p
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// Rows of the file; `PROBE_ROWS` overrides it (60,000 rows fill one `_source` chunk).
const ROWS: usize = 120_000;
const BATCH_ROWS: usize = 8_192;

/// Deterministic filler that zstd cannot fold away entirely.
fn filler(state: &mut u64, len: usize) -> String {
    const ALPHABET: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(len);
    while out.len() < len {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        let mut word = *state;
        for _ in 0..16 {
            out.push(ALPHABET[(word & 15) as usize] as char);
            word >>= 4;
        }
    }
    out.truncate(len);
    out
}

fn build_file(rows: usize) -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("user_id", DataType::Utf8, true),
    ]));
    let mut writer = VixWriter::new(&schema, VixWriterOptions::default(), false);
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let newest = 1_795_620_000_000_000i64;
    for start in (0..rows).step_by(BATCH_ROWS) {
        let end = (start + BATCH_ROWS).min(rows);
        let ts: Vec<i64> = (start..end).map(|row| newest - row as i64).collect();
        let users: Vec<String> = (start..end)
            .map(|row| format!("u-{:06}", row % 4000))
            .collect();
        let sources: Vec<String> = ts
            .iter()
            .zip(&users)
            .map(|(ts, user)| {
                format!(
                    r#"{{"_timestamp":{ts},"user_id":"{user}","request":{{"uri":"/user.v1.UserService/UserInfo","body":"{}"}}}}"#,
                    filler(&mut state, 900)
                )
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(users)),
            ],
        )
        .expect("batch");
        writer
            .push_batch_with_source(&batch, &StringArray::from(sources), None)
            .expect("push");
    }
    let (data, _index) = writer.finish().expect("finish");
    Bytes::from(data)
}

/// Bytes of the long (out-of-line) values the batches reference.
fn referenced_bytes(batches: &[RecordBatch]) -> usize {
    batches
        .iter()
        .map(|batch| {
            let source = batch
                .column_by_name("_source")
                .expect("_source")
                .as_any()
                .downcast_ref::<arrow::array::StringViewArray>()
                .expect("string view");
            source.iter().flatten().map(str::len).sum::<usize>()
        })
        .sum()
}

fn scan(docs: &VixDocs, rows: &[u64]) -> Vec<RecordBatch> {
    let mut selected = roaring::RoaringTreemap::new();
    for row in rows {
        selected.insert(*row);
    }
    let projection = vec![
        "_timestamp".to_string(),
        "_source".to_string(),
        "user_id".to_string(),
    ];
    let mut batches = Vec::new();
    docs.scan_docs_selection_opts(
        Some(&projection),
        Some(Selection::IncludeRoaring(selected)),
        None,
        &[],
        None,
        0,
        &mut |batch| {
            if std::env::var("PROBE_TRACE").is_ok() {
                println!(
                    "    batch {:>3}: live {:>7} KB, peak so far {:>7} KB",
                    batches.len(),
                    LIVE.load(Ordering::Relaxed) / 1024,
                    PEAK.load(Ordering::Relaxed) / 1024
                );
            }
            batches.push(own_columns(batch));
            Ok(())
        },
    )
    .expect("scan");
    batches
}

/// `PROBE_OWN=<column>[,<column>]`: replace those columns of each emitted
/// batch by a copy that owns its values, to attribute what a batch keeps.
fn own_columns(batch: RecordBatch) -> RecordBatch {
    let Ok(names) = std::env::var("PROBE_OWN") else {
        return batch;
    };
    let mut columns = batch.columns().to_vec();
    for name in names.split(',') {
        let index = batch.schema().index_of(name).expect("PROBE_OWN column");
        let data = columns[index].to_data();
        let mut copy = arrow::array::MutableArrayData::new(vec![&data], false, data.len());
        copy.try_extend(0, 0, data.len()).expect("copy column");
        let mut owned = arrow::array::make_array(copy.freeze());
        if let Some(views) = owned
            .as_any()
            .downcast_ref::<arrow::array::StringViewArray>()
        {
            owned = Arc::new(views.gc());
        }
        columns[index] = owned;
    }
    RecordBatch::try_new(batch.schema(), columns).expect("owned batch")
}

fn report(label: &str, docs: &VixDocs, rows: &[u64]) {
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    if std::env::var("PROBE_TRACE").is_ok() {
        println!("    start: live {} KB", before / 1024);
    }
    let batches = scan(docs, rows);
    let held = LIVE.load(Ordering::Relaxed) - before;
    let peak = PEAK.load(Ordering::Relaxed) - before;
    let produced: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let arrow_bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    let referenced = referenced_bytes(&batches);
    println!(
        "{label:<46} rows {produced:>5} in {:>3} batches | referenced {:>7} KB | arrow reports {:>7} KB | heap kept alive {:>8} KB | peak {:>8} KB",
        batches.len(),
        referenced / 1024,
        arrow_bytes / 1024,
        held / 1024,
        peak / 1024,
    );
    drop(batches);
    let after = LIVE.load(Ordering::Relaxed) - before;
    assert!(
        after.abs() < 4 * 1024 * 1024,
        "the scan itself retained {after} bytes after its batches were dropped"
    );
}

fn main() {
    let rows = std::env::var("PROBE_ROWS")
        .ok()
        .map(|value| value.parse().expect("PROBE_ROWS"))
        .unwrap_or(ROWS);
    let data = build_file(rows);
    println!("file {} MB, {rows} rows", data.len() >> 20);
    let docs = VixDocs::open(data).expect("open");
    // A full scan emits one batch per stored chunk: its row counts are the
    // chunk boundaries.
    let mut chunks: Vec<std::ops::Range<u64>> = Vec::new();
    let mut next = 0u64;
    docs.scan_docs_selection_opts(
        Some(&["_timestamp".to_string()]),
        None,
        None,
        &[],
        None,
        0,
        &mut |batch| {
            chunks.push(next..next + batch.num_rows() as u64);
            next += batch.num_rows() as u64;
            Ok(())
        },
    )
    .expect("chunk scan");
    println!(
        "{} chunks of {} rows (last {})",
        chunks.len(),
        chunks[0].end - chunks[0].start,
        chunks[chunks.len() - 1].end - chunks[chunks.len() - 1].start
    );
    let at = |chunk: &std::ops::Range<u64>, share: f64| {
        chunk.start + ((chunk.end - chunk.start) as f64 * share) as u64
    };
    let one_late: Vec<u64> = chunks.iter().map(|c| at(c, 0.6)).collect();
    let one_early: Vec<u64> = chunks.iter().map(|c| at(c, 0.05)).collect();
    let two_adjacent: Vec<u64> = chunks
        .iter()
        .flat_map(|c| [at(c, 0.6), at(c, 0.6) + 1])
        .collect();
    let two_apart: Vec<u64> = chunks
        .iter()
        .flat_map(|c| [at(c, 0.4), at(c, 0.8)])
        .collect();
    let forty_spread: Vec<u64> = chunks
        .iter()
        .flat_map(|c| (0..40).map(move |i| at(c, 0.3 + 0.015 * i as f64)))
        .collect();
    let dense_run: Vec<u64> = chunks
        .iter()
        .flat_map(|c| at(c, 0.5)..at(c, 0.5) + 2000)
        .collect();
    report("1 row per chunk, at 60% of the chunk", &docs, &one_late);
    report("1 row per chunk, at 5% of the chunk", &docs, &one_early);
    report("2 adjacent rows per chunk", &docs, &two_adjacent);
    report("2 rows per chunk, far apart", &docs, &two_apart);
    report("40 rows per chunk, spread", &docs, &forty_spread);
    report("2000 consecutive rows per chunk", &docs, &dense_run);
}
