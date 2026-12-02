// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-or-later

use arrow::{
    array::{Array, BooleanArray, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::physical_plan::PhysicalExpr;
use vortex_index::{VixWriter, VixWriterOptions};

use super::*;
use crate::index::{AllConditionsSkipped, Condition, pruning::file_candidates_safe};

fn schema(dtype: DataType) -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("body", dtype, true),
    ]))
}

fn write_file(batch: &RecordBatch, stored_type: DataType, fts: bool, max_raw: usize) -> VixReader {
    let mut writer = VixWriter::new(
        &schema(stored_type),
        VixWriterOptions {
            fts_field_names: if fts { vec!["body".into()] } else { vec![] },
            max_raw_term_len: max_raw,
            row_group_size: 32,
            ..Default::default()
        },
        false,
    );
    writer
        .push_batch_with_source(
            batch,
            &StringArray::from(vec!["{}"; batch.num_rows()]),
            None,
        )
        .unwrap();
    let (data, index) = writer.finish().unwrap();
    VixReader::open_with_index(data.into(), index.map(Into::into)).unwrap()
}

fn strings(values: Vec<Option<String>>) -> RecordBatch {
    RecordBatch::try_new(
        schema(DataType::Utf8),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..values.len()).map(|i| i as i64 + 1),
            )),
            Arc::new(StringArray::from(values)),
        ],
    )
    .unwrap()
}

fn normalized_or(values: &[&str]) -> Condition {
    Condition::NormalizedOr(Box::new(Condition::In(
        "body".into(),
        values.iter().map(|v| v.to_string()).collect(),
        false,
    )))
}

fn index(condition: Condition) -> IndexCondition {
    IndexCondition {
        conditions: vec![condition],
    }
}

fn evaluate(reader: &VixReader, condition: &IndexCondition) -> anyhow::Result<RawVixResult> {
    evaluate_vix_index(
        "rc6-coverage",
        reader,
        condition,
        None,
        (0, i64::MAX),
        true,
        None,
        None,
        None,
    )
}

fn assert_rows(
    reader: &VixReader,
    condition: &IndexCondition,
    expr: &Arc<dyn PhysicalExpr>,
    batch: &RecordBatch,
) -> usize {
    let result = expr
        .evaluate(batch)
        .unwrap()
        .into_array(batch.num_rows())
        .unwrap();
    let truth = result.as_any().downcast_ref::<BooleanArray>().unwrap();
    let expected: Vec<usize> = (0..batch.num_rows())
        .filter(|&i| truth.is_valid(i) && truth.value(i))
        .collect();
    let candidates = match evaluate(reader, condition) {
        Ok(RawVixResult::Bitmap {
            bitmap,
            has_skipped,
            ..
        }) => {
            if !has_skipped {
                assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), expected);
            }
            Some(bitmap)
        }
        Ok(RawVixResult::ExactNoMatch) => Some(BooleanBuffer::new_unset(batch.num_rows())),
        Ok(RawVixResult::PartialFields) => None,
        Err(e) if e.is::<AllConditionsSkipped>() => None,
        other => panic!("unexpected evaluation: {other:?}"),
    };
    let actual: Vec<usize> = expected
        .iter()
        .copied()
        .filter(|&i| candidates.as_ref().is_none_or(|bits| bits.value(i)))
        .collect();
    assert_eq!(actual, expected, "condition {condition:?}");
    candidates.map_or(batch.num_rows(), |bits| bits.count_set_bits())
}

#[test]
fn rc6_oversize_prefix_fails_open_before_postings() {
    let batch = strings(vec![
        Some("prefix-long-omitted".into()),
        Some("prefix".into()),
        None,
    ]);
    let reader = write_file(&batch, DataType::Utf8, false, 8);
    assert_eq!(reader.field_oversize_skips("body"), 1);
    assert!(!reader.partial_fields().contains("body"));
    let cond = index(Condition::Prefix("body".into(), "prefix".into()));
    assert!(!file_candidates_safe(&cond, &reader).unwrap());
    assert!(matches!(
        evaluate(&reader, &cond).unwrap(),
        RawVixResult::PartialFields
    ));
    let expr = cond.conditions[0]
        .to_physical_expr(&batch.schema(), &[])
        .unwrap();
    assert_eq!(assert_rows(&reader, &cond, &expr, &batch), 3);
}

#[test]
fn rc6_numeric_fts_and_raw_drift_fail_open_even_after_string_cast() {
    let input = RecordBatch::try_new(
        schema(DataType::Int64),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![Some(123), Some(-42), None])),
        ],
    )
    .unwrap();
    let scanned = strings(vec![Some("123".into()), Some("-42".into()), None]);
    for stored in [DataType::Int64, DataType::Utf8] {
        for fts in [false, true] {
            let reader = write_file(&input, stored.clone(), fts, 1024);
            assert!(!reader.partial_fields().contains("body"));
            for leaf in [
                normalized_or(&["123", "-42"]),
                Condition::Prefix("body".into(), "12".into()),
            ] {
                let cond = index(leaf);
                assert!(!file_candidates_safe(&cond, &reader).unwrap());
                assert!(matches!(
                    evaluate(&reader, &cond).unwrap(),
                    RawVixResult::PartialFields
                ));
                let expr = cond.conditions[0]
                    .to_physical_expr(&scanned.schema(), &[])
                    .unwrap();
                assert_rows(&reader, &cond, &expr, &scanned);
            }
            // The added guard does not change pre-existing equality/IN paths.
            assert!(
                file_candidates_safe(
                    &index(Condition::In("body".into(), vec!["123".into()], false)),
                    &reader
                )
                .unwrap()
            );
            // A non-numeric query also needs a stored string-type proof.
            assert_eq!(
                file_candidates_safe(&index(normalized_or(&["alpha", "beta"])), &reader).unwrap(),
                stored == DataType::Utf8
            );
        }
    }
}

#[test]
fn rc6_randomized_file_candidates_equal_full_scan() {
    let phrases = [
        "database password",
        "rotation stopped",
        "unrelated event",
        "数据库",
        "你好😀",
        "",
        "!!!",
        "a%b",
        "a_b",
        "a\\b",
    ];
    let mut state = 0xfeed_592b_u64;
    let mut next = || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        state
    };
    let values = (0..4096)
        .map(|row| {
            if row % 31 == 0 {
                None
            } else {
                Some(format!(
                    "{} {}",
                    phrases[(next() >> 32) as usize % phrases.len()],
                    phrases[(next() >> 32) as usize % phrases.len()]
                ))
            }
        })
        .collect();
    let batch = strings(values);
    let fields = [("body".to_string(), DataType::Utf8)].into_iter().collect();
    let mut narrowed = 0;
    for fts in [false, true] {
        let reader = write_file(&batch, DataType::Utf8, fts, 1024);
        for i in 0..64 {
            let row = (next() as usize % batch.num_rows()) as u64;
            let values = reader.read_docs_column_rows("body", &[row]).unwrap();
            let values = arrow::compute::cast(&values, &DataType::Utf8).unwrap();
            let value = values.as_any().downcast_ref::<StringArray>().unwrap();
            let text = if value.is_null(0) {
                "unrelated"
            } else {
                value.value(0)
            };
            let condition = if i % 2 == 0 {
                normalized_or(&[text, "database password"])
            } else {
                Condition::Prefix("body".into(), phrases[i % phrases.len()].into())
            };
            // Empty prefixes are deliberately not extracted from LIKE '%'.
            if matches!(&condition, Condition::Prefix(_, s) if s.is_empty()) {
                continue;
            }
            let expr = condition.to_physical_expr(&batch.schema(), &[]).unwrap();
            let extracted = Condition::from_physical_expr(&expr, &fields);
            // Rebuilt IN loses provenance by design; keep the actual OR marker here.
            let condition = if matches!(condition, Condition::NormalizedOr(..)) {
                condition
            } else {
                extracted
            };
            let cond = index(condition);
            if assert_rows(&reader, &cond, &expr, &batch) < batch.num_rows() {
                narrowed += 1;
            }
        }
    }
    assert!(narrowed >= 64, "expected useful narrowing, got {narrowed}");
}

#[test]
fn rc6_guard_checks_nested_conditions_and_scalar_spellings() {
    let batch = strings(vec![Some("alpha".into())]);
    let reader = write_file(&batch, DataType::Utf8, true, 1024);
    for value in [
        "true", "false", "NaN", "inf", "Infinity", "+4", "-4", ".5", "0.5", "12e3",
    ] {
        let leaf = normalized_or(&["alpha", value]);
        for wrapper in [
            leaf.clone(),
            Condition::Not(Box::new(leaf.clone())),
            Condition::Or(vec![
                Condition::Equal("body".into(), "alpha".into()),
                leaf.clone(),
            ]),
            Condition::And(vec![leaf]),
        ] {
            assert!(
                !file_candidates_safe(&index(wrapper), &reader).unwrap(),
                "{value}"
            );
        }
    }
    for prefix in ["t", "f", "Na", "in", "-", ".", "12"] {
        assert!(
            !file_candidates_safe(
                &index(Condition::Prefix("body".into(), prefix.into())),
                &reader
            )
            .unwrap(),
            "{prefix}"
        );
    }
    assert!(file_candidates_safe(&index(normalized_or(&["alpha", "beta"])), &reader).unwrap());
    assert!(
        !file_candidates_safe(
            &index(Condition::Prefix("missing".into(), "alpha".into())),
            &reader
        )
        .unwrap()
    );
}

#[test]
fn rc6_bool_float_drift_uses_full_scan_for_scalar_text() {
    use arrow::array::{ArrayRef, Float64Array};

    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        Arc::new(Float64Array::from(vec![
            Some(1.25),
            Some(-3.0),
            None,
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
        ])),
    ];
    for column in columns {
        let input = RecordBatch::try_new(
            schema(column.data_type().clone()),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..column.len()).map(|i| i as i64 + 1),
                )),
                column,
            ],
        )
        .unwrap();
        for fts in [false, true] {
            let reader = write_file(&input, DataType::Utf8, fts, 1024);
            let strings_column = reader.read_docs_column("body").unwrap();
            let strings_column = arrow::compute::cast(&strings_column, &DataType::Utf8).unwrap();
            let strings_column = strings_column
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let scanned = strings(
                strings_column
                    .iter()
                    .map(|s| s.map(str::to_string))
                    .collect(),
            );
            for text in strings_column.iter().flatten() {
                for condition in [
                    normalized_or(&[text, "alpha"]),
                    Condition::Prefix("body".into(), text.chars().take(1).collect()),
                ] {
                    let cond = index(condition);
                    assert!(!file_candidates_safe(&cond, &reader).unwrap(), "{text}");
                    let expr = cond.conditions[0]
                        .to_physical_expr(&scanned.schema(), &[])
                        .unwrap();
                    assert_rows(&reader, &cond, &expr, &scanned);
                }
            }
        }
    }
}

#[test]
fn fix1_ipv4_prefix_and_normalized_or_stay_indexed() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("action", DataType::Utf8, true),
        Field::new("dstaddr", DataType::Utf8, true),
        Field::new("srcaddr", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(StringArray::from(vec![
                Some("ACCEPT"),
                Some("ACCEPT"),
                Some("REJECT"),
                Some("ACCEPT"),
                Some("ACCEPT"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("172.31.88.88"),
                Some("172.31.82.3"),
                Some("172.31.88.88"),
                Some("172.31.23.231"),
                Some("10.0.0.1"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("199.201.10.5"),
                Some("199.201.99.1"),
                Some("199.201.10.5"),
                Some("172.31.1.2"),
                Some("199.201.10.5"),
            ])),
        ],
    )
    .unwrap();
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            fts_field_names: vec![],
            max_raw_term_len: 1024,
            row_group_size: 32,
            ..Default::default()
        },
        false,
    );
    writer
        .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; 5]), None)
        .unwrap();
    let (data, idx) = writer.finish().unwrap();
    let reader = VixReader::open_with_index(data.into(), idx.map(Into::into)).unwrap();

    // T5 pattern: IPv4 prefix `199.201.` must NOT be rejected as scalar text.
    let t5 = IndexCondition {
        conditions: vec![
            Condition::Equal("action".into(), "ACCEPT".into()),
            Condition::Equal("dstaddr".into(), "172.31.88.88".into()),
            Condition::Prefix("srcaddr".into(), "199.201.".into()),
        ],
    };
    assert!(file_candidates_safe(&t5, &reader).unwrap());
    match evaluate(&reader, &t5).unwrap() {
        RawVixResult::Bitmap {
            bitmap,
            ..
        } => {
            assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), vec![0]);
        }
        other => panic!("expected Bitmap for T5 IPv4 prefix, got {other:?}"),
    }

    // NormalizedOr over IPv4 addresses must stay indexed.
    let ipv4_or = index(Condition::NormalizedOr(Box::new(Condition::In(
        "dstaddr".into(),
        vec!["172.31.82.3".into(), "172.31.23.231".into()],
        false,
    ))));
    assert!(file_candidates_safe(&ipv4_or, &reader).unwrap());
    match evaluate(&reader, &ipv4_or).unwrap() {
        RawVixResult::Bitmap {
            bitmap,
            ..
        } => {
            assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), vec![1, 3]);
        }
        other => panic!("expected Bitmap for IPv4 NormalizedOr, got {other:?}"),
    }
}

#[test]
fn fix1_per_conjunct_safety_preserves_safe_and_siblings() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("region_code", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec![
                Some("vida-bizserver"),
                Some("vida-bizserver"),
                Some("other-service"),
                Some("vida-bizserver"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("+81"),
                Some("+1"),
                Some("+86"),
                Some("+86"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("cue phone verify ok"),
                Some("cue phone verify ok"),
                Some("cue phone verify ok"),
                Some("unrelated payload"),
            ])),
        ],
    )
    .unwrap();
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            fts_field_names: vec!["body".into()],
            max_raw_term_len: 1024,
            row_group_size: 32,
            ..Default::default()
        },
        false,
    );
    writer
        .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; 4]), None)
        .unwrap();
    let (data, idx) = writer.finish().unwrap();
    let reader = VixReader::open_with_index(data.into(), idx.map(Into::into)).unwrap();

    // T7 pattern: region_code IN ('+81', '+86') parses as numeric f64 (+81/+86) so
    // that single conjunct fails its scalar-drift guard, while safe siblings
    // `service_name = 'vida-bizserver'` and `match_all('cue phone')` STILL prune!
    let t7 = IndexCondition {
        conditions: vec![
            Condition::Equal("service_name".into(), "vida-bizserver".into()),
            Condition::MatchAll("cue phone".into()),
            Condition::NormalizedOr(Box::new(Condition::In(
                "region_code".into(),
                vec!["+81".into(), "+86".into()],
                false,
            ))),
        ],
    };
    assert!(!file_candidates_safe(&t7, &reader).unwrap());
    let fts_fields = vec!["body".to_string()];
    let eval_t7 = evaluate_vix_index(
        "rc6-coverage",
        &reader,
        &t7,
        None,
        (0, i64::MAX),
        true,
        None,
        None,
        Some(&fts_fields),
    )
    .unwrap();
    match eval_t7 {
        RawVixResult::Bitmap {
            bitmap,
            has_skipped,
            ..
        } => {
            assert!(has_skipped, "unsafe region_code conjunct must keep filter-back");
            // Rows 0 and 1 match service_name='vida-bizserver' AND match_all('cue phone');
            // rows 2 and 3 are pruned by VIX even though region_code was skipped!
            assert_eq!(bitmap.set_indices().collect::<Vec<_>>(), vec![0, 1]);
        }
        other => panic!("expected pruned Bitmap instead of PartialFields, got {other:?}"),
    }

    // When a safe sibling proves no rows exist in the file, the whole file is eliminated
    // (zero set bits -> VixSearchResult::NoMatch) even if another conjunct is unsafe!
    let absent_svc = IndexCondition {
        conditions: vec![
            Condition::Equal("service_name".into(), "nonexistent-service".into()),
            Condition::NormalizedOr(Box::new(Condition::In(
                "region_code".into(),
                vec!["+81".into(), "+86".into()],
                false,
            ))),
        ],
    };
    match evaluate(&reader, &absent_svc).unwrap() {
        RawVixResult::ExactNoMatch => {}
        RawVixResult::Bitmap { bitmap, .. } => {
            assert_eq!(bitmap.count_set_bits(), 0, "safe sibling must eliminate all rows");
        }
        other => panic!("expected zero-match elimination, got {other:?}"),
    }
}

#[test]
fn fix2_like_superset_narrows_fts_and_raw_without_false_negatives() {
    use datafusion::physical_plan::expressions::LikeExpr;
    use datafusion::physical_plan::expressions::{Column, Literal};
    use datafusion::scalar::ScalarValue;

    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
        Field::new("url", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
            Arc::new(StringArray::from(vec![
                Some("nexus-service"),
                Some("nexus-service"),
                Some("o2-node_builder-v2"),
                Some("o2-nodeXbuilder-v2"),
                Some("web-api"),
                Some("web-api"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("stripe event sub_1UcJYQHkfKp4fCS9NtjzqeNf invoice_submission_failed"),
                Some("edge case subX1UcJYQHkfKp4fCS9NtjzqeNf matches sql underscore"),
                Some("order_12345 completed"),
                Some("ordinary log line without target tokens"),
                Some("sub_other_id only"),
                Some("completely unrelated message"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("https://example.com/health"),
                Some("https://example.com/health"),
                Some("https://example.com/health"),
                Some("https://example.com/health"),
                Some("https://ipcheck-ufkf7d5t.internal/jobs/scheduled/run"),
                Some("https://ipcheck-ufkf7d5t.internal/jobs/manual/run"),
            ])),
        ],
    )
    .unwrap();
    let mut writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            fts_field_names: vec!["body".into(), "url".into()],
            max_raw_term_len: 1024,
            row_group_size: 32,
            ..Default::default()
        },
        false,
    );
    writer
        .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; 6]), None)
        .unwrap();
    let (data, idx) = writer.finish().unwrap();
    let reader = VixReader::open_with_index(data.into(), idx.map(Into::into)).unwrap();

    let cases: &[(&str, usize, &str, Vec<usize>, usize)] = &[
        // FTS LIKE with `_`: MUST match BOTH row 0 (`sub_1UcJ...`) AND row 1 (`subX1UcJ...`)
        // while pruning rows 2..6!
        ("body", 2, "%sub_1UcJYQHkfKp4fCS9NtjzqeNf%", vec![0, 1], 2),
        // FTS LIKE with multiple `_`: narrows strictly to row 0.
        ("body", 2, "%invoice_submission_failed%", vec![0], 1),
        // FTS LIKE with alphanumeric + numeric segment: `order` proves non-scalar!
        ("body", 2, "%order_12345%", vec![2], 1),
        // Raw-term LIKE with `_`: MUST match BOTH row 2 (`node_builder`) AND row 3 (`nodeXbuilder`)!
        ("service_name", 1, "%node_builder%", vec![2, 3], 2),
        // FTS LIKE with interior `%`: narrows strictly to row 4 (not row 5!).
        ("url", 3, "%ipcheck-ufkf7d5t%scheduled%", vec![4], 1),
    ];

    for &(field, col_idx, pattern, ref expected, max_candidates) in cases {
        let cond = index(Condition::Like(field.into(), pattern.into()));
        let expr: Arc<dyn PhysicalExpr> = Arc::new(LikeExpr::new(
            false,
            false,
            Arc::new(Column::new(field, col_idx)),
            Arc::new(Literal::new(ScalarValue::Utf8(Some(pattern.into())))),
        ));
        let (candidates, has_skipped) = match evaluate(&reader, &cond).unwrap() {
            RawVixResult::Bitmap {
                bitmap,
                has_skipped,
                ..
            } => (bitmap, has_skipped),
            other => panic!("expected Bitmap for {field} LIKE {pattern}, got {other:?}"),
        };
        assert!(
            has_skipped,
            "Condition::Like must ALWAYS retain DataFusion LikeExpr filter ({field} LIKE {pattern})"
        );
        let cand_rows: Vec<usize> = candidates.set_indices().collect();
        assert!(
            cand_rows.len() <= max_candidates,
            "{field} LIKE {pattern} candidates={cand_rows:?} exceeded {max_candidates}"
        );
        // Verify exact DataFusion LikeExpr on the candidate superset equals brute force.
        let truth_arr = expr.evaluate(&batch).unwrap().into_array(batch.num_rows()).unwrap();
        let truth = truth_arr.as_any().downcast_ref::<BooleanArray>().unwrap();
        let filtered: Vec<usize> = cand_rows
            .into_iter()
            .filter(|&r| truth.is_valid(r) && truth.value(r))
            .collect();
        assert_eq!(filtered, *expected, "mismatch for {field} LIKE {pattern}");
    }

    // Signed special float substrings (`%-inf%`, `%+nan%`) must fail open on drift guard.
    for pat in ["%-inf%", "%+inf%", "%-nan%", "%+nan%", "%123_456%"] {
        let cond = index(Condition::Like("body".into(), pat.into()));
        assert!(
            !file_candidates_safe(&cond, &reader).unwrap(),
            "scalar substring pattern {pat} must fail open"
        );
    }

    // On a columns-complete file, a LIKE/Prefix on an absent column is safe and
    // eliminates the file via FieldCap::Absent (zero set bits / ExactNoMatch).
    let mut cc_writer = VixWriter::new(
        &schema,
        VixWriterOptions {
            fts_field_names: vec!["body".into()],
            max_raw_term_len: 1024,
            row_group_size: 32,
            columns_complete: true,
            ..Default::default()
        },
        false,
    );
    cc_writer
        .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; 6]), None)
        .unwrap();
    let (cc_data, cc_idx) = cc_writer.finish().unwrap();
    let cc_reader = VixReader::open_with_index(cc_data.into(), cc_idx.map(Into::into)).unwrap();
    for absent_cond in [
        index(Condition::Like("absent_col".into(), "%sub_1UcJ%".into())),
        index(Condition::Prefix("absent_col".into(), "199.201.".into())),
    ] {
        assert!(file_candidates_safe(&absent_cond, &cc_reader).unwrap());
        match evaluate(&cc_reader, &absent_cond).unwrap() {
            RawVixResult::ExactNoMatch => {}
            RawVixResult::Bitmap { bitmap, .. } => assert_eq!(bitmap.count_set_bits(), 0),
            other => panic!("expected absent-column elimination, got {other:?}"),
        }
    }
}

#[test]
#[ignore]
fn bench_fix1_fix2_vix_pruning_vs_full_scan() {
    use std::time::Instant;
    use arrow::compute::filter_record_batch;
    use datafusion::physical_plan::expressions::{BinaryExpr, Column, LikeExpr, Literal};
    use datafusion::logical_expr::Operator;
    use datafusion::scalar::ScalarValue;

    // Simulate a realistic 20-file time-range scan (20 files x 20,000 rows = 400,000 rows):
    // 19 files contain normal background traffic (0 hits for the target incident),
    // 1 file contains 20 clustered incident rows (mirroring prod rare log lookup across hours).
    const NUM_FILES: usize = 20;
    const ROWS_PER_FILE: usize = 20_000;
    const HITS_IN_TARGET_FILE: usize = 20;
    const RUNS: usize = 3;

    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("action", DataType::Utf8, true),
        Field::new("dstaddr", DataType::Utf8, true),
        Field::new("srcaddr", DataType::Utf8, true),
        Field::new("region_code", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
        Field::new("url", DataType::Utf8, true),
    ]));
    const VOCAB: &[&str] = &[
        "req", "span", "status", "latency", "region", "worker", "cache", "retry",
        "auth", "grpc", "cipher", "bytes", "queue", "tenant", "webhook", "event",
        "gateway", "handler", "cluster", "metrics", "tracing", "payload", "session", "service",
    ];
    // Realistic log dictionary: repeated vocabulary + bounded numeric/bucket values
    // (instead of 1.4M purely random hex tokens).
    let make_log_tail = |f: usize, i: usize| -> String {
        let mut s = String::with_capacity(280);
        let mut x = ((f as u64) << 32 | i as u64) ^ 0x9e37_79b9_7f4a_7c15;
        for _ in 0..12 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let w = VOCAB[((x >> 32) as usize) % VOCAB.len()];
            let v = ((x >> 16) as u32) % 4096;
            use std::fmt::Write;
            let _ = write!(s, " {w}=v{v}");
        }
        s
    };

    let mut files: Vec<(bytes::Bytes, VixReader)> = Vec::with_capacity(NUM_FILES);
    let mut total_bytes = 0usize;
    for f in 0..NUM_FILES {
        let mut ts = Vec::with_capacity(ROWS_PER_FILE);
        let mut service_name = Vec::with_capacity(ROWS_PER_FILE);
        let mut action = Vec::with_capacity(ROWS_PER_FILE);
        let mut dstaddr = Vec::with_capacity(ROWS_PER_FILE);
        let mut srcaddr = Vec::with_capacity(ROWS_PER_FILE);
        let mut region_code = Vec::with_capacity(ROWS_PER_FILE);
        let mut body = Vec::with_capacity(ROWS_PER_FILE);
        let mut url = Vec::with_capacity(ROWS_PER_FILE);
        let is_target_file = f == NUM_FILES / 2;

        for i in 0..ROWS_PER_FILE {
            ts.push(1_733_000_000_000_000i64 - ((f * ROWS_PER_FILE + i) as i64) * 1000);
            // Clustered hits inside one row group of the single target file.
            let hit = is_target_file && (500..500 + HITS_IN_TARGET_FILE).contains(&i);
            service_name.push(if hit {
                "o2-node_builder-worker".to_string()
            } else if is_target_file && (600..600 + HITS_IN_TARGET_FILE).contains(&i) {
                "vida-bizserver".to_string()
            } else {
                format!("nexus-service-{}", i % 8)
            });
            let vida_hit = is_target_file && (600..600 + HITS_IN_TARGET_FILE).contains(&i);
            action.push(if hit || i % 3 == 0 { "ACCEPT" } else { "REJECT" }.to_string());
            dstaddr.push(if hit || i % 5 == 0 {
                "172.31.88.88".to_string()
            } else {
                format!("172.31.{}.{}", (i % 100) + 1, (i % 200) + 1)
            });
            srcaddr.push(if hit {
                format!("199.201.10.{}", (i % 250) + 1)
            } else {
                format!("10.{}.{}.{}", (i % 100) + 1, (i % 100) + 1, (i % 200) + 1)
            });
            region_code.push(if i % 2 == 0 { "+81" } else { "+1" }.to_string());
            let tail = make_log_tail(f, i);
            body.push(if hit {
                format!("stripe webhook sub_1UcJYQHkfKp4fCS9NtjzqeNf invoice_submission_failed{tail}")
            } else if vida_hit {
                format!("cue phone verification dispatched{tail}")
            } else {
                format!("normal application event processed latency_ms=12 status=ok{tail}")
            });
            url.push(if hit {
                format!("https://ipcheck-ufkf7d5t.prod.internal/api/v1/scheduled/check?id={i}")
            } else {
                format!("https://api.prod.internal/api/v1/health/check?id={}", i % 64)
            });
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ts)),
                Arc::new(StringArray::from(service_name)),
                Arc::new(StringArray::from(action)),
                Arc::new(StringArray::from(dstaddr)),
                Arc::new(StringArray::from(srcaddr)),
                Arc::new(StringArray::from(region_code)),
                Arc::new(StringArray::from(body)),
                Arc::new(StringArray::from(url)),
            ],
        )
        .unwrap();
        let mut writer = VixWriter::new(
            &schema,
            VixWriterOptions {
                fts_field_names: vec!["body".into(), "url".into()],
                max_raw_term_len: 1024,
                row_group_size: 4096,
                ..Default::default()
            },
            false,
        );
        writer
            .push_batch_with_source(&batch, &StringArray::from(vec!["{}"; ROWS_PER_FILE]), None)
            .unwrap();
        let (data, idx) = writer.finish().unwrap();
        let data_bytes: bytes::Bytes = data.into();
        total_bytes += data_bytes.len();
        let reader = VixReader::open_with_index(data_bytes.clone(), idx.map(Into::into)).unwrap();
        files.push((data_bytes, reader));
    }

    let scan_and_filter = |data_bytes: &bytes::Bytes,
                           selection: Option<vortex::scan::selection::Selection>,
                           proj: &[&str],
                           pred: &Arc<dyn PhysicalExpr>|
     -> (usize, usize) {
        let docs = vortex_index::VixDocs::open(data_bytes.clone()).unwrap();
        let proj_strings: Vec<String> = proj.iter().map(|s| (*s).to_string()).collect();
        let mut scanned_rows = 0usize;
        let mut matched_rows = 0usize;
        docs.scan_docs_selection_opts(
            Some(&proj_strings),
            selection,
            None,
            &[],
            None,
            0,
            &mut |b| {
                scanned_rows += b.num_rows();
                let mask = pred.evaluate(&b)?.into_array(b.num_rows())?;
                let mask = mask.as_any().downcast_ref::<BooleanArray>().unwrap();
                let out = filter_record_batch(&b, mask)?;
                matched_rows += out.num_rows();
                Ok(())
            },
        )
        .unwrap();
        (scanned_rows, matched_rows)
    };

    let lit = |s: &str| -> Arc<dyn PhysicalExpr> {
        Arc::new(Literal::new(ScalarValue::Utf8View(Some(s.into()))))
    };
    let col = |name: &str, idx: usize| -> Arc<dyn PhysicalExpr> { Arc::new(Column::new(name, idx)) };
    let eq = |c: Arc<dyn PhysicalExpr>, v: &str| -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(c, Operator::Eq, lit(v)))
    };
    let and = |a: Arc<dyn PhysicalExpr>, b: Arc<dyn PhysicalExpr>| -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(a, Operator::And, b))
    };
    let like = |c: Arc<dyn PhysicalExpr>, p: &str| -> Arc<dyn PhysicalExpr> {
        Arc::new(LikeExpr::new(false, false, c, lit(p)))
    };

    struct Case {
        name: &'static str,
        proj: Vec<&'static str>,
        cond: IndexCondition,
        pred: Arc<dyn PhysicalExpr>,
    }

    let cases = vec![
        Case {
            name: "Fix1-A (T5 IPv4 prefix 199.201.)",
            proj: vec!["action", "dstaddr", "srcaddr", "body"],
            cond: IndexCondition {
                conditions: vec![
                    Condition::Equal("action".into(), "ACCEPT".into()),
                    Condition::Equal("dstaddr".into(), "172.31.88.88".into()),
                    Condition::Prefix("srcaddr".into(), "199.201.".into()),
                ],
            },
            pred: and(
                and(eq(col("action", 0), "ACCEPT"), eq(col("dstaddr", 1), "172.31.88.88")),
                like(col("srcaddr", 2), "199.201.%"),
            ),
        },
        Case {
            name: "Fix1-B (T7 numeric OR + safe siblings)",
            proj: vec!["service_name", "region_code", "body"],
            cond: IndexCondition {
                conditions: vec![
                    Condition::Equal("service_name".into(), "vida-bizserver".into()),
                    Condition::MatchAll("cue phone".into()),
                    Condition::NormalizedOr(Box::new(Condition::In(
                        "region_code".into(),
                        vec!["+81".into(), "+86".into()],
                        false,
                    ))),
                ],
            },
            pred: and(
                and(eq(col("service_name", 0), "vida-bizserver"), eq(col("region_code", 1), "+81")),
                like(col("body", 2), "%cue phone%"),
            ),
        },
        Case {
            name: "Fix2-A (T1 FTS LIKE %sub_1UcJYQ...%)",
            proj: vec!["service_name", "body"],
            cond: IndexCondition {
                conditions: vec![
                    Condition::Like("body".into(), "%sub_1UcJYQHkfKp4fCS9NtjzqeNf%".into()),
                ],
            },
            pred: like(col("body", 1), "%sub_1UcJYQHkfKp4fCS9NtjzqeNf%"),
        },
        Case {
            name: "Fix2-B (T8 raw-term LIKE %node_builder%)",
            proj: vec!["service_name", "body"],
            cond: IndexCondition {
                conditions: vec![Condition::Like("service_name".into(), "%node_builder%".into())],
            },
            pred: like(col("service_name", 0), "%node_builder%"),
        },
        Case {
            name: "Fix2-C (T12 FTS LIKE %ipcheck-ufkf7d5t%scheduled%)",
            proj: vec!["url", "body"],
            cond: IndexCondition {
                conditions: vec![Condition::Like("url".into(), "%ipcheck-ufkf7d5t%scheduled%".into())],
            },
            pred: like(col("url", 0), "%ipcheck-ufkf7d5t%scheduled%"),
        },
    ];

    eprintln!(
        "=== BENCH Fix 1 & Fix 2 (files={NUM_FILES}, total_rows={}, total_vix={:.2} MiB, runs={RUNS}) ===",
        NUM_FILES * ROWS_PER_FILE,
        total_bytes as f64 / (1024.0 * 1024.0)
    );
    let fts_fields = vec!["body".to_string(), "url".to_string()];
    for c in &cases {
        // BEFORE: legacy behavior fell back to full scan across all 20 files
        let t0 = Instant::now();
        let mut before_scanned = 0;
        let mut before_matched = 0;
        for _ in 0..RUNS {
            before_scanned = 0;
            before_matched = 0;
            for (data_bytes, _) in &files {
                let (s, m) = scan_and_filter(data_bytes, None, &c.proj, &c.pred);
                before_scanned += s;
                before_matched += m;
            }
        }
        let before_ms = t0.elapsed().as_secs_f64() * 1000.0 / RUNS as f64;

        // AFTER: per-file VIX evaluate -> eliminate 0-hit files -> candidate-only scan
        let t1 = Instant::now();
        let mut after_scanned = 0;
        let mut after_matched = 0;
        let mut files_pruned = 0usize;
        for _ in 0..RUNS {
            after_scanned = 0;
            after_matched = 0;
            files_pruned = 0;
            for (data_bytes, reader) in &files {
                let res = evaluate_vix_index(
                    "bench",
                    reader,
                    &c.cond,
                    None,
                    (0, i64::MAX),
                    true,
                    None,
                    None,
                    Some(&fts_fields),
                )
                .unwrap();
                match res {
                    RawVixResult::ExactNoMatch => {
                        files_pruned += 1;
                    }
                    RawVixResult::Bitmap { bitmap, .. } => {
                        if bitmap.count_set_bits() == 0 {
                            files_pruned += 1;
                            continue;
                        }
                        let row_bitmap = config::meta::stream::RowIdBitmap::from_dense(&bitmap);
                        let sel = Some(vortex::scan::selection::Selection::IncludeRoaring(
                            row_bitmap.to_roaring_treemap(),
                        ));
                        let (s, m) = scan_and_filter(data_bytes, sel, &c.proj, &c.pred);
                        after_scanned += s;
                        after_matched += m;
                    }
                    other => panic!("{}: unexpected VIX result {other:?}", c.name),
                }
            }
        }
        let after_ms = t1.elapsed().as_secs_f64() * 1000.0 / RUNS as f64;
        assert_eq!(before_matched, after_matched, "{}: exact match count mismatch", c.name);
        eprintln!(
            "[{}] before={:.2}ms (scanned={} rows, 0/{} files pruned) | after={:.2}ms (scanned={} rows, {}/{} files pruned, matched={}) | speedup={:.1}x",
            c.name,
            before_ms,
            before_scanned,
            NUM_FILES,
            after_ms,
            after_scanned,
            files_pruned,
            NUM_FILES,
            after_matched,
            before_ms / after_ms.max(0.001)
        );
    }
}
