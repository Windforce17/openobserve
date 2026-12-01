// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-or-later

//! `LIKE 'prefix%'` and OR / AND trees on a token-indexed (full-text) field,
//! end to end against real small index files: the rows the index path
//! returns equal a brute-force filter over every row — the token superset
//! is only ever a candidate set, the row-level verification decides — and
//! the files of a window are answered by the index instead of being scanned
//! whole.

use arrow::{
    array::{Array, BooleanArray, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use config::meta::stream::FileMeta;
use datafusion::{
    physical_plan::{
        PhysicalExpr,
        expressions::{Column, LikeExpr, Literal},
    },
    scalar::ScalarValue,
};
use vortex_index::{VixWriter, VixWriterOptions};

use super::*;
use crate::index::{AllConditionsSkipped, Condition};

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]))
}

/// One batch of `body` values, newest row first (`_timestamp` = `max_ts`
/// minus the row number).
fn batch(bodies: &[Option<String>], max_ts: i64) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..bodies.len() as i64).map(|row| max_ts - row),
            )),
            Arc::new(StringArray::from_iter(bodies.iter().map(|b| b.as_deref()))),
        ],
    )
    .unwrap()
}

/// A core file (data object, index sidecar) whose `body` is a full-text
/// field: token-indexed only, with the writer's default token limits.
fn core_file(batch: &RecordBatch) -> (Vec<u8>, Vec<u8>) {
    let timestamps = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let bodies = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    // writers omit NULLs from `_source`
    let sources: Vec<String> = (0..batch.num_rows())
        .map(|row| {
            let ts = timestamps.value(row);
            if bodies.is_null(row) {
                format!(r#"{{"_timestamp":{ts}}}"#)
            } else {
                format!(
                    r#"{{"_timestamp":{ts},"body":{}}}"#,
                    serde_json::to_string(bodies.value(row)).unwrap()
                )
            }
        })
        .collect();
    let mut writer = VixWriter::new(
        &schema(),
        VixWriterOptions {
            fts_field_names: vec!["body".to_string()],
            ..Default::default()
        },
        false,
    );
    writer
        .push_batch_with_source(batch, &StringArray::from(sources), None)
        .unwrap();
    let (data, index) = writer.finish().unwrap();
    (data, index.expect("a core file writer emits a sidecar"))
}

fn reader(batch: &RecordBatch) -> VixReader {
    let (data, index) = core_file(batch);
    let reader = VixReader::open_with_index(data.into(), Some(index.into())).unwrap();
    assert!(reader.fts_fields().contains("body"));
    assert!(
        !reader.has_term_capability("body"),
        "the fixture must be token-indexed ONLY, like a full-text field"
    );
    reader
}

fn owned(bodies: &[Option<&str>]) -> Vec<Option<String>> {
    bodies.iter().map(|b| b.map(str::to_string)).collect()
}

/// The brute-force answer: the rows whose non-NULL value passes `matches`.
fn brute_force(bodies: &[Option<String>], matches: impl Fn(&str) -> bool) -> Vec<usize> {
    bodies
        .iter()
        .enumerate()
        .filter(|(_, body)| body.as_deref().is_some_and(&matches))
        .map(|(row, _)| row)
        .collect()
}

/// The rows a physical filter is TRUE for, over EVERY row of the batch —
/// what a whole-file scan with the filter re-applied returns.
fn scan_filter(expr: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Vec<usize> {
    let values = expr
        .evaluate(batch)
        .unwrap()
        .into_array(batch.num_rows())
        .unwrap();
    let values = values.as_any().downcast_ref::<BooleanArray>().unwrap();
    (0..batch.num_rows())
        .filter(|&row| values.is_valid(row) && values.value(row))
        .collect()
}

fn evaluate(
    reader: &VixReader,
    condition: &IndexCondition,
    mode: Option<IndexOptimizeMode>,
) -> anyhow::Result<RawVixResult> {
    evaluate_vix_index(
        "token-superset",
        reader,
        condition,
        mode,
        (0, i64::MAX),
        true,
        None,
        None,
        None,
    )
}

fn single(condition: Condition) -> IndexCondition {
    IndexCondition {
        conditions: vec![condition],
    }
}

/// Every way one file answers `condition` returns exactly the `expected`
/// rows (the brute-force answer):
///
/// - the plain row-id contract hands the scan a candidate bitmap flagged as a superset
///   (`has_skipped`, so the filter is re-applied): it contains every expected row, and re-applying
///   the filter on the candidates alone leaves exactly the expected rows;
/// - a LIMIT select and a count verify the candidates in the index phase and are exact.
///
/// Returns the candidate rows of the superset.
fn assert_exact_rows(
    reader: &VixReader,
    batch: &RecordBatch,
    condition: &IndexCondition,
    expected: &[usize],
) -> Vec<usize> {
    // the scan-side filter over every row is the same predicate
    let filter = condition
        .to_physical_expr(batch.schema().as_ref(), &[])
        .unwrap();
    assert_eq!(
        scan_filter(&filter, batch),
        expected,
        "{condition:?}: the scan filter over all rows must equal the brute force"
    );

    let candidates: Vec<usize> = match evaluate(reader, condition, None).unwrap() {
        RawVixResult::Bitmap {
            bitmap,
            has_skipped,
            ..
        } => {
            assert!(
                has_skipped,
                "{condition:?}: a token superset must never be reported exact"
            );
            bitmap.set_indices().collect()
        }
        // an empty candidate set is exact as it is: a token is absent
        RawVixResult::ExactNoMatch => Vec::new(),
        other => panic!("{condition:?}: expected a candidate bitmap, got {other:?}"),
    };
    for row in expected {
        assert!(
            candidates.contains(row),
            "{condition:?}: matching row {row} is missing from the candidates {candidates:?}"
        );
    }
    let candidate_rows: Vec<u64> = candidates.iter().map(|&row| row as u64).collect();
    let refiltered: Vec<usize> = if candidate_rows.is_empty() {
        Vec::new()
    } else {
        let read = reader
            .read_docs_columns_rows(&["body"], &candidate_rows)
            .unwrap();
        let filter = condition
            .to_physical_expr(read.schema().as_ref(), &[])
            .unwrap();
        scan_filter(&filter, &read)
            .into_iter()
            .map(|position| candidates[position])
            .collect()
    };
    assert_eq!(
        refiltered, expected,
        "{condition:?}: the filter re-applied on the candidates"
    );

    let select = IndexOptimizeMode::SimpleSelect(batch.num_rows(), false);
    let selected: Vec<usize> = match evaluate(reader, condition, Some(select)).unwrap() {
        RawVixResult::SelectCandidates { candidates, .. } => {
            let mut rows: Vec<usize> = candidates.iter().map(|&(_, doc)| doc as usize).collect();
            rows.sort_unstable();
            rows
        }
        RawVixResult::ExactNoMatch => Vec::new(),
        other => panic!("{condition:?}: expected verified select candidates, got {other:?}"),
    };
    assert_eq!(selected, expected, "{condition:?}: LIMIT select rows");

    match evaluate(reader, condition, Some(IndexOptimizeMode::SimpleCount)).unwrap() {
        RawVixResult::Count { count, has_skipped } => {
            assert!(!has_skipped, "{condition:?}: the verified count is exact");
            assert_eq!(count as usize, expected.len(), "{condition:?}: count");
        }
        RawVixResult::ExactNoMatch => assert!(expected.is_empty(), "{condition:?}: count"),
        other => panic!("{condition:?}: expected a count, got {other:?}"),
    }
    candidates
}

/// The file cannot serve `condition` from its index at all — today's
/// behaviour for a shape without a token superset: the file is scanned
/// whole with the filter re-applied.
fn assert_unserved(reader: &VixReader, condition: &IndexCondition) {
    for mode in [
        None,
        Some(IndexOptimizeMode::SimpleSelect(10, false)),
        Some(IndexOptimizeMode::SimpleCount),
    ] {
        match evaluate(reader, condition, mode.clone()) {
            Err(e) if e.is::<AllConditionsSkipped>() => {}
            other => panic!("{condition:?} under {mode:?}: expected a whole-file skip, {other:?}"),
        }
    }
}

const PREFIX: &str = "Archive pending widget";

fn prefix_bodies() -> Vec<Option<String>> {
    let continued = format!("{PREFIX}{}", "x".repeat(80));
    owned(&[
        Some("Archive pending widget for batch 1"),   // 0: match
        Some("Archive pending widgets again"),        // 1: match, the last run continues
        Some("Archive pending widget"),               // 2: match, the value is the prefix
        Some("pending Archive widget for batch 1"),   // 3: the tokens in another order
        Some("Archive the pending widget"),           // 4: the tokens, not contiguous
        Some("archive pending widget in lower case"), // 5: the tokens, another case
        Some("Archive pending"),                      // 6: the tokens, shorter than the prefix
        // 7: match — the continued last run is an 86-byte token the
        // writer does not index
        Some(continued.as_str()),
        None,                                     // 8
        Some("unrelated line without the words"), // 9
        Some("Archive pending widget→done"),      // 10: match, a non-ASCII delimiter follows
        Some("Archive  pending widget"),          // 11: the tokens, two spaces
        Some("Archive everything"),               // 12: one of the tokens only
        Some("Archive pending widget\nline 2"),   // 13: match across a line break
        Some(""),                                 // 14
        Some("用户admin登录成功"),                // 15
        Some("用户administrator登录"),            // 16
        Some("用 户admin"),                       // 17: the CJK tokens, separated
        Some("户用admin"),                        // 18: the CJK tokens, swapped
        Some("café latte"),                       // 19
        Some("cafés du monde"),                   // 20
        Some("caf é"),                            // 21: `caf` and `é`, separated
    ])
}

/// `body LIKE 'Archive pending widget%'` on a full-text field returns
/// exactly the rows a brute-force `starts_with` returns. The rows that
/// carry the prefix's tokens without starting with it ARE candidates of
/// the token superset — the row-level verification is what drops them —
/// and the row whose last run continues into a token too long to be
/// indexed is still found.
#[test]
fn like_prefix_on_token_field_returns_exactly_the_brute_force_rows() {
    let bodies = prefix_bodies();
    let batch = batch(&bodies, 1_000);
    let reader = reader(&batch);

    // the planner's own translation of the SQL predicate
    let like: Arc<dyn PhysicalExpr> = Arc::new(LikeExpr::new(
        false,
        false,
        Arc::new(Column::new("body", 1)),
        Arc::new(Literal::new(ScalarValue::Utf8(Some(format!("{PREFIX}%"))))),
    ));
    let fields: HashMap<String, DataType> =
        [("body".to_string(), DataType::Utf8)].into_iter().collect();
    let planned = Condition::from_physical_expr(&like, &fields);
    assert_eq!(planned, Condition::Prefix("body".into(), PREFIX.into()));

    let expected = brute_force(&bodies, |body| body.starts_with(PREFIX));
    assert_eq!(expected, vec![0, 1, 2, 7, 10, 13]);
    assert_eq!(scan_filter(&like, &batch), expected, "the SQL LIKE itself");

    let candidates = assert_exact_rows(&reader, &batch, &single(planned), &expected);
    for decoy in [3, 4, 5, 6, 11] {
        assert!(
            candidates.contains(&decoy),
            "row {decoy} carries the prefix's tokens: it must reach the verification, which \
             drops it"
        );
    }
    for other in [8, 9, 12, 14, 15, 19] {
        assert!(
            !candidates.contains(&other),
            "row {other} lacks the prefix's tokens: the index must not select it"
        );
    }
}

/// More prefix shapes over the same file, each against the brute force:
/// a prefix closed by a delimiter, one whose only complete token is the
/// first word, non-ASCII prefixes — and the shapes without any complete
/// token, which the file still cannot serve.
#[test]
fn like_prefix_shapes_on_token_field_match_the_brute_force() {
    let bodies = prefix_bodies();
    let batch = batch(&bodies, 1_000);
    let reader = reader(&batch);

    for prefix in [
        "Archive pending ",
        "Archive ",
        "archive pending widget in",
        "Archive pending widget\n",
        "Archive pending widget for batch 2",
        "用户admin",
        "用户admin登",
        "café",
        "cafés d",
        "Zebra crossing ahead",
    ] {
        let expected = brute_force(&bodies, |body| body.starts_with(prefix));
        let condition = single(Condition::Prefix("body".into(), prefix.into()));
        let candidates = assert_exact_rows(&reader, &batch, &condition, &expected);
        assert!(
            candidates.len() < batch.num_rows(),
            "{prefix:?}: the token superset must narrow the file"
        );
    }
    // the CJK and accented decoys reach the verification and are dropped
    let condition = single(Condition::Prefix("body".into(), "用户admin".into()));
    let expected = brute_force(&bodies, |body| body.starts_with("用户admin"));
    assert_eq!(expected, vec![15, 16]);
    assert_eq!(
        assert_exact_rows(&reader, &batch, &condition, &expected),
        vec![15, 16, 17, 18]
    );
    let condition = single(Condition::Prefix("body".into(), "café".into()));
    let expected = brute_force(&bodies, |body| body.starts_with("café"));
    assert_eq!(expected, vec![19, 20]);
    assert_eq!(
        assert_exact_rows(&reader, &batch, &condition, &expected),
        vec![19, 20, 21]
    );

    // no complete index token: a single open run, short runs, delimiters
    for prefix in ["Archive", "Arc", "caf", "用", "a b c", "[", "x-y"] {
        let expected = brute_force(&bodies, |body| body.starts_with(prefix));
        let condition = single(Condition::Prefix("body".into(), prefix.into()));
        if prefix == "用" {
            // a non-ASCII alphanumeric char is a complete token by itself
            assert_exact_rows(&reader, &batch, &condition, &expected);
        } else {
            assert_unserved(&reader, &condition);
        }
    }
}

fn str_match(needle: &str, case_sensitive: bool) -> Condition {
    Condition::StrMatch("body".into(), needle.into(), case_sensitive)
}

/// OR / AND trees on a full-text field return exactly the brute-force
/// rows: an OR of two `str_match`, an OR mixing equality with a
/// case-insensitive `str_match`, an AND nested inside an OR, and an OR of
/// prefixes. An OR with one arm that has no token superset stays unserved.
#[test]
fn or_trees_on_token_field_return_exactly_the_brute_force_rows() {
    let bodies = owned(&[
        Some("sync webhook sent"),               // 0
        Some("xxworker42yy token"),              // 1
        Some("presync webhooks"),                // 2: the needle inside longer tokens
        Some("sync the webhook"),                // 3: the tokens, not contiguous
        Some("webhook sync"),                    // 4: the tokens, swapped
        Some("worker 42 split"),                 // 5
        None,                                    // 6
        Some("unrelated words"),                 // 7
        Some("Sync Webhook mixed case"),         // 8: the tokens, another case
        Some("both: sync webhook and worker42"), // 9
        Some("unrelated words and more"),        // 10: the tokens of row 7's value
        Some("both: nothing else"),              // 11
    ]);
    let batch = batch(&bodies, 2_000);
    let reader = reader(&batch);

    // OR of two str_match
    let condition = single(Condition::Or(vec![
        str_match("sync webhook", true),
        str_match("worker42", true),
    ]));
    let expected = brute_force(&bodies, |body| {
        body.contains("sync webhook") || body.contains("worker42")
    });
    assert_eq!(expected, vec![0, 1, 2, 9]);
    let candidates = assert_exact_rows(&reader, &batch, &condition, &expected);
    for decoy in [3, 4, 8] {
        assert!(
            candidates.contains(&decoy),
            "row {decoy} must reach the verification"
        );
    }
    assert!(!candidates.contains(&7) && !candidates.contains(&5));

    // OR mixing an equality with a case-insensitive str_match
    let condition = single(Condition::Or(vec![
        Condition::Equal("body".into(), "unrelated words".into()),
        str_match("SYNC Webhook", false),
    ]));
    let expected = brute_force(&bodies, |body| {
        body == "unrelated words" || body.to_lowercase().contains("sync webhook")
    });
    assert_eq!(expected, vec![0, 2, 7, 8, 9]);
    let candidates = assert_exact_rows(&reader, &batch, &condition, &expected);
    assert!(
        candidates.contains(&10),
        "row 10 carries the equality's tokens: only the verification drops it"
    );

    // AND nested inside OR, with a prefix arm
    let condition = single(Condition::Or(vec![
        Condition::And(vec![
            str_match("sync", true),
            Condition::Prefix("body".into(), "both: ".into()),
        ]),
        str_match("worker42", true),
    ]));
    let expected = brute_force(&bodies, |body| {
        (body.contains("sync") && body.starts_with("both: ")) || body.contains("worker42")
    });
    assert_eq!(expected, vec![1, 9]);
    let candidates = assert_exact_rows(&reader, &batch, &condition, &expected);
    assert!(
        !candidates.contains(&11) && !candidates.contains(&0),
        "the AND arm needs both members' tokens"
    );

    // OR of two prefixes
    let condition = single(Condition::Or(vec![
        Condition::Prefix("body".into(), "sync webhook ".into()),
        Condition::Prefix("body".into(), "both: sync".into()),
    ]));
    let expected = brute_force(&bodies, |body| {
        body.starts_with("sync webhook ") || body.starts_with("both: sync")
    });
    assert_eq!(expected, vec![0, 9]);
    assert_exact_rows(&reader, &batch, &condition, &expected);

    // one arm without a token superset: the whole OR is unserved, as today
    assert_unserved(
        &reader,
        &single(Condition::Or(vec![
            str_match("sync webhook", true),
            str_match(" x", true),
        ])),
    );
    // a negation is never served
    assert_unserved(
        &reader,
        &single(Condition::Not(Box::new(Condition::Prefix(
            "body".into(),
            "sync webhook ".into(),
        )))),
    );
}

/// Store one core file (data object and sidecar) in the local object store
/// and describe it like the file list does.
async fn store_file(key: &str, bodies: &[Option<String>], max_ts: i64) -> FileKey {
    let (data, index) = core_file(&batch(bodies, max_ts));
    let account = infra::storage::get_account("org", key).unwrap_or_default();
    let sidecar_key = config::vix_sidecar_key(key, 0).expect("a core key has a sidecar key");
    let (data_len, index_len) = (data.len(), index.len());
    infra::storage::put(&account, key, bytes::Bytes::from(data))
        .await
        .expect("put data object");
    infra::storage::put(&account, &sidecar_key, bytes::Bytes::from(index))
        .await
        .expect("put index sidecar");
    let rows = bodies.len() as i64;
    FileKey {
        key: key.to_string(),
        account,
        meta: FileMeta {
            min_ts: max_ts - rows + 1,
            max_ts,
            records: rows,
            compressed_size: data_len as i64,
            index_size: index_len as i64,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// What `vix_search` left for the scan after one query over the window.
#[derive(Debug, PartialEq, Eq)]
struct Routed {
    /// files left without a row selection: scanned whole, filter re-applied
    whole_file_scans: usize,
    /// files left with a row selection: the scan reads only those rows
    row_selected_files: usize,
    /// rows the selections hand to the scan
    selected_rows: u64,
    /// every remaining selection is the exact predicate (no re-filter)
    selections_exact: bool,
    add_filter_back: bool,
}

const WINDOW_FILES: usize = 12;
const FILE_ROWS: usize = 40;

/// The synthetic window: 3 files with 3 matching rows and 2 decoys each,
/// 2 files with 2 decoys each, 7 files without the prefix's tokens.
async fn store_window(name: &str) -> (Vec<FileKey>, usize) {
    let mut files = Vec::with_capacity(WINDOW_FILES);
    let mut matching_rows = 0;
    for file in 0..WINDOW_FILES {
        let mut bodies: Vec<Option<String>> = (0..FILE_ROWS)
            .map(|row| Some(format!("request {file}-{row} served in {} ms", row * 7 + 3)))
            .collect();
        if file < 5 {
            bodies[4] = Some("pending Archive widget (words in another order)".into());
            bodies[21] = Some(format!("Archive the pending widget of file {file}"));
        }
        if file < 3 {
            bodies[2] = Some(format!("{PREFIX} for session {file}"));
            bodies[17] = Some(format!("{PREFIX}s of file {file}"));
            bodies[33] = Some(PREFIX.to_string());
        }
        matching_rows += brute_force(&bodies, |body| body.starts_with(PREFIX)).len();
        let key = format!("files/org/logs/{name}/2026/01/01/00/window-{file:02}.vix");
        files.push(store_file(&key, &bodies, 10_000 + file as i64 * 100).await);
    }
    (files, matching_rows)
}

async fn route(
    trace_id: &str,
    master: &[FileKey],
    mode: Option<IndexOptimizeMode>,
) -> (Routed, MultiResult) {
    // cold: no memoized readers, no memoized results
    for file in master {
        reader_cache::GLOBAL_CACHE.remove(&file.key);
    }
    vix_result_cache::GLOBAL_CACHE.remove_file_entries(master.iter().map(|f| f.key.as_str()));
    let params = Arc::new(crate::types::QueryParams {
        trace_id: trace_id.to_string(),
        org_id: "org".to_string(),
        stream: datafusion::common::TableReference::from("t"),
        stream_type: StreamType::Logs,
        stream_name: "t".to_string(),
        time_range: (0, 100_000),
        work_group: None,
        use_inverted_index: true,
        full_text_fields: Some(vec!["body".to_string()]),
    });
    let mut files = master.to_vec();
    let condition = single(Condition::Prefix("body".into(), PREFIX.into()));
    let (_took, add_filter_back, result) = vix_search(params, &mut files, Some(condition), mode)
        .await
        .unwrap();
    let whole_file_scans = files.iter().filter(|f| f.selection.is_none()).count();
    let selected_rows = files
        .iter()
        .map(|file| match &file.selection {
            Some(FileSelection::Rows(rows)) => rows.matched(),
            _ => 0,
        })
        .sum();
    let routed = Routed {
        whole_file_scans,
        row_selected_files: files.len() - whole_file_scans,
        selected_rows,
        selections_exact: files.iter().all(|file| file.selection_exact),
        add_filter_back,
    };
    (routed, result)
}

/// End-to-end check over a 12-file window for a prefix predicate
/// (`body LIKE 'Archive pending widget%'`,
/// `body` full-text): how many files `vix_search` leaves for a whole-file
/// scan. Before the change every file was (no conjunct servable); now the
/// index answers all of them — the 7 files without the tokens are
/// eliminated, the 2 decoy-only files are eliminated by the verification,
/// and the 3 matching files keep an exact selection of their matching rows.
#[tokio::test(flavor = "multi_thread")]
async fn like_prefix_window_is_answered_by_the_index_not_whole_file_scans() {
    let (master, matching_rows) = store_window("prefix-window").await;
    assert_eq!(matching_rows, 9);
    let total_rows = (WINDOW_FILES * FILE_ROWS) as u64;

    let select = IndexOptimizeMode::SimpleSelect(1_000, false);
    let (selected, select_result) = route("prefix-select", &master, Some(select)).await;
    let (counted, count_result) = route(
        "prefix-count",
        &master,
        Some(IndexOptimizeMode::SimpleCount),
    )
    .await;
    let (row_ids, row_ids_result) = route("prefix-row-ids", &master, None).await;
    // one line per mode for the notes, printed before any assertion
    for (mode, routed, result) in [
        ("select", &selected, &select_result),
        ("count", &counted, &count_result),
        ("row-ids", &row_ids, &row_ids_result),
    ] {
        println!(
            "PREFIX-MEASURE mode={mode} files={WINDOW_FILES} rows={total_rows} \
             matching_rows={matching_rows} whole_file_scans={} row_selected_files={} \
             selected_rows={} selections_exact={} add_filter_back={} result={result:?}",
            routed.whole_file_scans,
            routed.row_selected_files,
            routed.selected_rows,
            routed.selections_exact,
            routed.add_filter_back,
        );
    }

    // LIMIT select mode: verified in the
    // index phase, only the matching rows of the 3 matching files remain
    assert_eq!(
        selected,
        Routed {
            whole_file_scans: 0,
            row_selected_files: 3,
            selected_rows: 9,
            selections_exact: true,
            add_filter_back: false,
        }
    );
    assert!(
        matches!(select_result, MultiResult::SimpleSelect(9)),
        "{select_result:?}"
    );
    // count: answered entirely by the index
    assert_eq!(
        counted,
        Routed {
            whole_file_scans: 0,
            row_selected_files: 0,
            selected_rows: 0,
            selections_exact: true,
            add_filter_back: false,
        }
    );
    assert!(
        matches!(count_result, MultiResult::Count(9)),
        "{count_result:?}"
    );
    // plain row ids: the superset candidates (9 matching rows + 10 decoys)
    // of the 5 token-carrying files go to the scan, filter re-applied —
    // never reported exact
    assert_eq!(
        row_ids,
        Routed {
            whole_file_scans: 0,
            row_selected_files: 5,
            selected_rows: 19,
            selections_exact: false,
            add_filter_back: true,
        }
    );
}
