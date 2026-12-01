// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! The docs-column string equality top-N over the querier's own fetch layer
//! (`plan_ranges`, the fetch byte gate, `FetchStats`) and evaluation memory:
//! what the `io_accounting` line reports for it, and that the answer is the
//! whole-object one.

use std::sync::{Arc, atomic::Ordering};

use arrow::{
    array::{ArrayRef, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema},
};
use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use tokio::runtime::Handle;
use vortex_index::{VixDocs, VixWriter, VixWriterOptions};

use super::source::{self, FetchStats, ReadOperation, StoreRangeSource};

/// `(rows, oldest timestamp)` per region. The timestamps of a region fall,
/// two rows per value, and every region starts above the end of the one
/// stored before it.
const REGIONS: [(usize, i64); 3] = [(24_000, 1_000_000), (16_000, 5_000_000), (8_000, 9_000_000)];

fn mix(row: usize, salt: u64) -> u64 {
    let mut x = (row as u64 ^ salt).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 29;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^ (x >> 32)
}

/// A file of three timestamp-descending regions whose `user_id` is `rare`
/// in one row of 1,777 and a long value unique to the row elsewhere, in no
/// order (so no zone's statistics exclude a value inside their range). The
/// long values give the column several stored leaves; the `_source` text is
/// incompressible and stored after the columns, so the object tail an open
/// fetches holds none of them.
fn fixture() -> (Bytes, Vec<(i64, u32)>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("user_id", DataType::Utf8, true),
    ]));
    let mut rows: Vec<(i64, String)> = Vec::new();
    for (count, base) in REGIONS {
        for index in 0..count {
            let row = rows.len();
            let user = if index % 1777 == 3 {
                "rare".to_string()
            } else {
                format!(
                    "user-{:012}-{}",
                    mix(row, 7) % 1_000_000_000_000,
                    "p".repeat(230)
                )
            };
            rows.push((base + ((count - index) / 2) as i64, user));
        }
    }
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))) as ArrayRef,
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.1.as_str()),
            )),
        ],
    )
    .unwrap();
    let text = StringArray::from_iter_values((0..rows.len()).map(|row| {
        format!(
            "{{\"r\":\"{:016x}{:016x}{:016x}\"}}",
            mix(row, 1),
            mix(row, 2),
            mix(row, 3)
        )
    }));
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            concat_row_order: true,
            docs_chunk_bytes: 1,
            ..Default::default()
        },
        false,
    );
    writer.push_batch_with_source(&batch, &text, None).unwrap();
    let (data, _) = writer.finish().unwrap();
    let matches = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row.1 == "rare")
        .map(|(id, row)| (row.0, id as u32))
        .collect();
    (Bytes::from(data), matches)
}

#[derive(Clone, Copy)]
struct Counters {
    logical_ranges: u64,
    batches: u64,
    physical_reads: u64,
}

fn counters(stats: &FetchStats) -> Counters {
    Counters {
        logical_ranges: stats.fetches.load(Ordering::Relaxed),
        batches: stats.batches.load(Ordering::Relaxed),
        physical_reads: stats.physical_fetches.load(Ordering::Relaxed),
    }
}

/// An ascending and a descending lookup of a value spread thinly over three
/// regions: each reaches the fetch layer as a few batches of many ranges,
/// which it coalesces into fewer reads, and returns what the whole object
/// in memory returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn top_n_reaches_the_fetch_layer_in_batches() {
    let (data, matches) = fixture();
    let whole = VixDocs::open(data.clone()).unwrap();
    assert_eq!(
        whole.ts_desc_row_ranges().map(|regions| regions.len()),
        Some(REGIONS.len()),
        "the fixture has one proven region per run of falling timestamps"
    );
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("docs-eq-batch.vix");
    store.put(&path, data.clone().into()).await.unwrap();
    for ascend in [true, false] {
        let expected = whole
            .eq_string_top_n("user_id", "rare", None, 500, ascend)
            .unwrap()
            .expect("a string column is servable");
        let mut by_time = matches.clone();
        by_time.sort_unstable_by_key(|&(ts, row)| if ascend { (ts, row) } else { (-ts, row) });
        let mut timestamps: Vec<i64> = expected.iter().map(|candidate| candidate.0).collect();
        assert_eq!(
            timestamps,
            by_time.iter().map(|m| m.0).collect::<Vec<_>>(),
            "every match, in timestamp order: ascend={ascend}"
        );
        timestamps.dedup();
        assert!(timestamps.len() > 20, "the lookup spans the regions");

        let source = StoreRangeSource::new(
            Arc::clone(&store),
            path.clone(),
            data.len() as u64,
            Handle::current(),
        );
        let stats = Arc::new(FetchStats::default());
        let operation = ReadOperation::new(Arc::clone(&stats), None);
        let permit =
            source::try_acquire_evaluation_under(256 << 20).expect("a free evaluation slot");
        let task_stats = Arc::clone(&stats);
        let (found, opened, done) = super::run_evaluation("docs-eq-batch", &operation, permit, {
            move || {
                let docs = VixDocs::open_ranged_data_only(Arc::new(source))?;
                let opened = counters(&task_stats);
                let found = docs.eq_string_top_n("user_id", "rare", None, 500, ascend)?;
                Ok((found, opened, counters(&task_stats)))
            }
        })
        .await
        .unwrap();
        assert_eq!(found, Some(expected), "ascend={ascend}");
        let logical_ranges = done.logical_ranges - opened.logical_ranges;
        let batches = done.batches - opened.batches;
        let physical_reads = done.physical_reads - opened.physical_reads;
        assert!(
            (1..=4).contains(&batches),
            "a few batches, got {batches}: ascend={ascend}"
        );
        assert!(
            logical_ranges >= 4 * batches,
            "a batch carries many ranges: {logical_ranges} in {batches}: ascend={ascend}"
        );
        assert!(
            physical_reads < logical_ranges,
            "ranges are coalesced: {physical_reads} reads for {logical_ranges}: ascend={ascend}"
        );
    }
}
