// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! Residual filtering INSIDE the index evaluation.
//!
//! An aggregate fast path needs an EXACT per-file match set. When the index
//! can only produce a superset (`has_skipped`: a multi-word `match_all`
//! whose token AND is weaker than the SQL substring predicate, an equality
//! on a token-indexed field narrowed to its tokens, a conjunct the file
//! cannot serve), the whole file used to fall to the scan branch: a second
//! index pass plus a DataFusion scan that re-opens every file's docs
//! footer (2 round trips, MBs of layout) and decodes the predicate columns'
//! chunks for a handful of rows — 30–50 s of a cold 48 h histogram, every
//! time, because a superset result is never memoised as exact.
//!
//! Here the superset is refined in place: the candidate rows' predicate
//! columns are point-read through the reader that is already open
//! ([`VixReader::read_docs_columns_rows`], one chunk read per touched
//! chunk) and the WHOLE condition is evaluated on them with the same
//! physical expression the scan branch would apply
//! ([`IndexCondition::to_physical_expr`] — identical semantics by
//! construction). The result is the exact bitmap: the aggregate collectors
//! run on it unchanged, the per-file result memoises as exact, and the scan
//! branch never sees the file.
//!
//! A LIMIT select (`SimpleSelect`) is refined for the same reason: the
//! best-first order and early stop ([`super::pruner`]) only count EXACT
//! candidates, so a superset select used to send every file's candidate
//! rows to a scan whose TopK had to see all of them. Refined, the newest
//! files' verified rows satisfy the limit and the remaining files are never
//! scanned. A refused select keeps its superset candidates for the scan.
//! The two shapes differ in two bounded ways ([`Shape`]): the touched-chunk
//! cap and the docs handle the point reads go through.
//!
//! Bounded on purpose: a superset that is most of the file (a dense token,
//! a value present in every row) would make the refinement a column scan of
//! the file under the index phase's concurrency, so above
//! [`RESIDUAL_MAX_ROWS`] candidates or the shape's touched-chunk cap
//! ([`RESIDUAL_MAX_CHUNKS`], [`select_chunk_cap`]) the file keeps today's
//! fallback. Only string-typed predicate columns qualify: numeric drift
//! rows carry scan-side coercions this path does not reproduce.

use arrow::{
    array::{Array, BooleanArray, BooleanBufferBuilder, RecordBatch},
    buffer::BooleanBuffer,
};
use arrow_schema::DataType;
use datafusion::{physical_plan::ColumnarValue, scalar::ScalarValue};
use vortex_index::{DocsPointReader, VixReader};

use crate::index::{Condition, IndexCondition};

/// The optimize-mode family a refinement serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shape {
    /// Count / histogram / top-N: every file of the window is refined (no
    /// early stop), so the chunk cap is the fixed [`RESIDUAL_MAX_CHUNKS`],
    /// and the point reads go through a DETACHED docs handle — its footer
    /// window dies with the refinement instead of being retained per file
    /// in the reader cache ([`VixReader::detached_docs`]); the collectors
    /// mostly fold the exact rows through the zone table without opening
    /// the docs blob themselves.
    Aggregate,
    /// `ORDER BY _timestamp LIMIT n`: only the best-first files the early
    /// stop needs are refined, under [`select_chunk_cap`], and the point
    /// reads go through the reader's OWN docs blob — the select arm reads
    /// the exact candidates' `_timestamp` through it right after, so the
    /// footer (1.4 MB, two round trips on a wide production file) is
    /// opened once for both instead of a detached open AND a retained one.
    Select,
}

/// The docs handle a refinement's point reads go through (see [`Shape`]).
enum Docs<'a> {
    Detached(DocsPointReader<'a>),
    Retained(&'a VixReader),
}

impl Docs<'_> {
    fn field_by_name(&self, name: &str) -> anyhow::Result<Option<arrow::datatypes::Field>> {
        match self {
            Docs::Detached(docs) => docs.field_by_name(name),
            Docs::Retained(reader) => reader.docs_field_by_name(name),
        }
    }

    fn read_columns_rows(&self, names: &[&str], rows: &[u64]) -> anyhow::Result<RecordBatch> {
        match self {
            Docs::Detached(docs) => docs.read_columns_rows(names, rows),
            Docs::Retained(reader) => Ok(reader.read_docs_columns_rows(names, rows)?),
        }
    }
}

/// Most candidate rows a superset may hold to be refined in the index phase.
/// The production family this serves (`match_all(phrase) AND service AND
/// body = value` histograms) leaves a few rows per file; `.200` cold runs:
/// ~4 per file over 2,300 files per follower.
pub(super) const RESIDUAL_MAX_ROWS: usize = 4096;

/// Most docs chunks an aggregate's candidates may touch: each one is a
/// column read of a few MB on merged files, in the one round trip the point
/// read costs — and every file of the window pays it, aggregates have no
/// early stop.
pub(super) const RESIDUAL_MAX_CHUNKS: usize = 8;

/// Byte budget behind [`select_chunk_cap`]: the WHOLE-chunk bytes (every
/// stored column) the touched chunks of a LIMIT select's candidates may
/// sum to. A loose upper bound of what the refinement reads — it decodes
/// only the predicate columns' segments of those chunks (`body` measured
/// at ~1 % of a merged `default/logs` chunk: 20 KB of 2.0 MB) — that needs
/// no footer: the docs blob's length over its chunk count.
pub(super) const RESIDUAL_SELECT_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// Most docs chunks a LIMIT select's candidates may touch: the chunks
/// [`RESIDUAL_SELECT_MAX_BYTES`] covers at this file's average chunk size,
/// never below [`RESIDUAL_MAX_CHUNKS`]. A select refines only the
/// best-first files its early stop needs, and a row-selected file the
/// refinement does not verify is scanned for ALL its projected columns on
/// the same chunks — so the per-file bound follows the memory the point
/// read may hold, not the fixed aggregate count: 2 MB chunks (a merged
/// `default/logs` file, 7k rows each) admit 33, 16 MiB chunks the
/// aggregate's 8. The production family (`service AND str_match(body)`,
/// 17 rows in 14 of 57 chunks per file) is refused by the aggregate cap
/// and admitted here for ~0.3 MB of `body` segments per file.
pub(super) fn select_chunk_cap(reader: &VixReader) -> usize {
    let chunks = match reader.zone_chunks() {
        Some(chunks) => chunks.len() as u64,
        None => {
            let group = reader.row_group_size() as u64;
            if group == 0 {
                return RESIDUAL_MAX_CHUNKS;
            }
            reader.row_count().div_ceil(group)
        }
    };
    if chunks == 0 {
        return RESIDUAL_MAX_CHUNKS;
    }
    let avg_chunk_bytes = (reader.docs_blob_len() / chunks).max(1);
    usize::try_from(RESIDUAL_SELECT_MAX_BYTES / avg_chunk_bytes)
        .unwrap_or(usize::MAX)
        .max(RESIDUAL_MAX_CHUNKS)
}

/// Why a superset was not refined; the caller falls back to the scan branch
/// exactly as before and the reason reaches the fast-path fallback counter.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    TooManyRows(usize),
    TooManyChunks(usize),
    TooManyBytes,
    /// A predicate column this file does not store as a docs column, or
    /// stores with a non-string type.
    UnsupportedColumn(String),
    /// A condition shape the physical rebuild cannot reproduce here.
    UnsupportedCondition,
    /// The full-text predicate has no column to evaluate against.
    NoFullTextColumn,
}

impl Refusal {
    pub(super) fn reason(&self) -> &'static str {
        match self {
            Refusal::TooManyRows(_) => "residual: too many candidate rows",
            Refusal::TooManyChunks(_) => "residual: too many candidate chunks",
            Refusal::TooManyBytes => "residual: predicate byte budget exceeded",
            Refusal::UnsupportedColumn(_) => "residual: unsupported column",
            Refusal::UnsupportedCondition => "residual: unsupported condition",
            Refusal::NoFullTextColumn => "residual: no full-text column",
        }
    }
}

/// Refine the superset `bitmap` of `condition` on `reader` to the exact
/// match set, or say why not. `inexact` indexes the conjuncts of
/// `condition.conditions` the index did not answer exactly
/// ([`crate::index::ConjunctVerdict`] other than `Exact`): only those are
/// re-evaluated — a term-indexed equality the postings already decided is
/// never read again. `fts_fields` is the query's full-text scope (the
/// stream's full-text fields, exactly what the scan's `match_all` rebuild
/// would read); fields the file does not store are dropped from the
/// disjunction — a column absent from the file is NULL in every row, and
/// `IS NOT NULL AND ... LIKE` is false on NULL, so the disjunct contributes
/// nothing either way.
///
/// `shape` picks the touched-chunk cap and the docs handle (see
/// [`Shape`]).
///
/// `Ok(Ok(exact))` is a bitmap of the reader's row count; an empty superset
/// is returned as-is (exact already). Errors are read/evaluation failures.
pub(super) fn refine_superset(
    reader: &VixReader,
    condition: &IndexCondition,
    inexact: &[usize],
    fts_fields: &[String],
    bitmap: &BooleanBuffer,
    shape: Shape,
) -> anyhow::Result<Result<BooleanBuffer, Refusal>> {
    let max_chunks = match shape {
        Shape::Aggregate => RESIDUAL_MAX_CHUNKS,
        Shape::Select => select_chunk_cap(reader),
    };
    let result = refine_superset_within(
        reader,
        condition,
        inexact,
        fts_fields,
        bitmap,
        RESIDUAL_MAX_ROWS,
        max_chunks,
        shape,
    )?;
    match result {
        Err(Refusal::TooManyRows(_) | Refusal::TooManyChunks(_)) if shape == Shape::Select => {
            refine_select_streaming(
                reader,
                condition,
                inexact,
                fts_fields,
                bitmap,
                RESIDUAL_SELECT_MAX_BYTES,
            )
        }
        other => Ok(other),
    }
}

/// Retry only selects refused by the old geometric caps. Aggregates and
/// already-admitted selects keep their existing progressive point reads.
pub(super) fn refine_select_streaming(
    reader: &VixReader,
    condition: &IndexCondition,
    inexact: &[usize],
    fts_fields: &[String],
    bitmap: &BooleanBuffer,
    max_bytes: u64,
) -> anyhow::Result<Result<BooleanBuffer, Refusal>> {
    vortex_index::check_read_cancelled()?;
    let mut conjuncts = Vec::with_capacity(inexact.len());
    for &index in inexact {
        let Some(conjunct) = condition.conditions.get(index) else {
            return Ok(Err(Refusal::UnsupportedCondition));
        };
        if !residual_supported_shape(conjunct) {
            return Ok(Err(Refusal::UnsupportedCondition));
        }
        conjuncts.push(conjunct.clone());
    }
    let condition = IndexCondition {
        conditions: conjuncts,
    };
    let schema = reader.docs_schema()?;
    let present_fts: Vec<String> = fts_fields
        .iter()
        .filter(|field| schema.index_of(field).is_ok())
        .cloned()
        .collect();
    if condition.conditions.iter().any(Condition::uses_full_text) && present_fts.is_empty() {
        return Ok(Err(Refusal::NoFullTextColumn));
    }
    let mut fields: Vec<String> = condition
        .get_schema_fields(&present_fts)
        .into_iter()
        .collect();
    fields.sort_unstable();
    if fields.is_empty() {
        return Ok(Ok(bitmap.clone()));
    }
    let mut indices = Vec::with_capacity(fields.len());
    for field in &fields {
        match schema.index_of(field) {
            Ok(index) if is_string_type(schema.field(index).data_type()) => indices.push(index),
            _ => return Ok(Err(Refusal::UnsupportedColumn(field.clone()))),
        }
    }
    let projected_schema = schema.project(&indices)?;
    let Ok(expression) = condition.to_physical_expr(&projected_schema, &present_fts) else {
        return Ok(Err(Refusal::UnsupportedCondition));
    };
    let columns: Vec<&str> = fields.iter().map(String::as_str).collect();
    let exact = reader.filter_docs_columns_rows(&columns, bitmap, max_bytes, &mut |batch| {
        let mut matches = BooleanBufferBuilder::new(batch.num_rows());
        for start in (0..batch.num_rows()).step_by(RESIDUAL_MAX_ROWS) {
            vortex_index::check_read_cancelled()?;
            let window = batch.slice(start, RESIDUAL_MAX_ROWS.min(batch.num_rows() - start));
            let values = expression
                .evaluate(&window)?
                .into_array(window.num_rows())?;
            let mask = values
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    anyhow::anyhow!("residual predicate did not evaluate to booleans")
                })?;
            if mask.len() != window.num_rows() {
                return Err(anyhow::anyhow!(
                    "residual predicate returned wrong row count"
                ));
            }
            for i in 0..mask.len() {
                matches.append(mask.is_valid(i) && mask.value(i));
            }
        }
        Ok(BooleanArray::new(matches.finish(), None))
    });
    match exact {
        Ok(exact) => Ok(exact.ok_or(Refusal::TooManyBytes)),
        Err(error)
            if error
                .chain()
                .any(|cause| cause.is::<super::source::EvaluationMemoryExhausted>()) =>
        {
            // The evaluation permit retains its sticky refusal; its outer check
            // still routes the file to the existing exact-scan fallback.
            Ok(Err(Refusal::TooManyBytes))
        }
        Err(error) => Err(error),
    }
}

/// [`refine_superset`] with explicit candidate-row and touched-chunk caps.
#[allow(clippy::too_many_arguments)]
pub(super) fn refine_superset_within(
    reader: &VixReader,
    condition: &IndexCondition,
    inexact: &[usize],
    fts_fields: &[String],
    bitmap: &BooleanBuffer,
    max_rows: usize,
    max_chunks: usize,
    shape: Shape,
) -> anyhow::Result<Result<BooleanBuffer, Refusal>> {
    let candidates = bitmap.count_set_bits();
    if candidates == 0 || inexact.is_empty() {
        return Ok(Ok(bitmap.clone()));
    }
    if candidates > max_rows {
        return Ok(Err(Refusal::TooManyRows(candidates)));
    }
    let rows: Vec<u64> = bitmap.set_indices().map(|row| row as u64).collect();
    let chunks = touched_chunks(reader, &rows);
    if chunks > max_chunks {
        return Ok(Err(Refusal::TooManyChunks(chunks)));
    }
    let conjuncts: Vec<&Condition> = inexact
        .iter()
        .filter_map(|&index| condition.conditions.get(index))
        .collect();
    if !conjuncts.iter().all(|c| residual_supported_shape(c)) {
        return Ok(Err(Refusal::UnsupportedCondition));
    }

    // the docs-blob footer — the one cost the scan branch paid per file
    // too: detached for an aggregate (the cached reader does not retain
    // it), the reader's own for a select (opened once with the select
    // arm's `_timestamp` read)
    let docs = match shape {
        Shape::Aggregate => Docs::Detached(reader.detached_docs()),
        Shape::Select => Docs::Retained(reader),
    };
    let mut present_fts = Vec::with_capacity(fts_fields.len());
    for field in fts_fields {
        if docs.field_by_name(field)?.is_some() {
            present_fts.push(field.clone());
        }
    }
    let uses_full_text = conjuncts.iter().any(|c| c.uses_full_text());
    if uses_full_text && present_fts.is_empty() {
        return Ok(Err(Refusal::NoFullTextColumn));
    }
    let mut plan: Vec<(&Condition, Vec<String>)> = conjuncts
        .iter()
        .filter(|c| !matches!(c, Condition::All()))
        .map(|c| {
            let mut fields: Vec<String> = c.get_schema_fields(&present_fts).into_iter().collect();
            fields.sort_unstable();
            (*c, fields)
        })
        .collect();
    if plan.iter().all(|(_, fields)| fields.is_empty()) {
        // conjuncts over no column (`All`) are exact by construction
        return Ok(Ok(bitmap.clone()));
    }
    for (_, fields) in &plan {
        for name in fields {
            match docs.field_by_name(name)? {
                Some(field) if is_string_type(field.data_type()) => {}
                _ => return Ok(Err(Refusal::UnsupportedColumn(name.clone()))),
            }
        }
    }

    // Progressive evaluation, one read per conjunct. Conjuncts run
    // narrowest-first (fewest columns), each only over the rows still
    // alive: the single-column equality (`body = v`) decodes one column
    // for the superset rows and eliminates most of them; the multi-column
    // `match_all` disjunction then reads every present full-text column of
    // the survivors in ONE batch — one round trip for a few rows' segments
    // (~2 MB on a 2,233-column production file) beats a column-by-column
    // walk that saves bytes but pays a ~80 ms round trip per column.
    // Semantics are the scan branch's exactly: the expression is
    // `to_physical_expr` of the same conjunct over the same present
    // columns (`IS NOT NULL AND ILIKE` per column, OR across columns), AND
    // across conjuncts, NULL never TRUE.
    plan.sort_by_key(|(_, fields)| fields.len());

    let mut alive = rows;
    for (conjunct, fields) in &plan {
        if alive.is_empty() {
            break;
        }
        let columns: Vec<&str> = fields.iter().map(String::as_str).collect();
        let Some(yes) = evaluate_rows(&docs, conjunct, &present_fts, &columns, &alive)? else {
            return Ok(Err(Refusal::UnsupportedCondition));
        };
        alive = yes;
    }

    let mut exact = BooleanBufferBuilder::new(bitmap.len());
    exact.append_n(bitmap.len(), false);
    for row in alive {
        exact.set_bit(row as usize, true);
    }
    Ok(Ok(exact.finish()))
}

/// Evaluate one conjunct over `rows` (ascending), reading only `columns`
/// (`fst_scope` is the full-text scope the physical rebuild sees). Returns
/// the rows that evaluate TRUE, or `None` when the conjunct has no physical
/// form over these columns.
fn evaluate_rows(
    docs: &Docs<'_>,
    conjunct: &Condition,
    fst_scope: &[String],
    columns: &[&str],
    rows: &[u64],
) -> anyhow::Result<Option<Vec<u64>>> {
    let mut yes = Vec::new();
    for window in rows.chunks(65_536) {
        let batch = docs.read_columns_rows(columns, window)?;
        let Ok(expr) = conjunct.to_physical_expr(batch.schema().as_ref(), fst_scope) else {
            return Ok(None);
        };
        match expr.evaluate(&batch)? {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => yes.extend(window),
            ColumnarValue::Scalar(_) => {}
            ColumnarValue::Array(array) => {
                let mask = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| {
                        anyhow::anyhow!("residual predicate did not evaluate to booleans")
                    })?;
                if mask.len() != window.len() {
                    return Err(anyhow::anyhow!(
                        "residual predicate mask has {} rows for {} candidates",
                        mask.len(),
                        window.len()
                    ));
                }
                for (i, &row) in window.iter().enumerate() {
                    if mask.is_valid(i) && mask.value(i) {
                        yes.push(row);
                    }
                }
            }
        }
    }
    Ok(Some(yes))
}

/// Distinct docs chunks the sorted `rows` fall in (zone map when the file
/// has one, else the fixed row-group size; 1 when neither is known).
fn touched_chunks(reader: &VixReader, rows: &[u64]) -> usize {
    if let Some(chunks) = reader.zone_chunks() {
        let mut touched = 0usize;
        let mut next = 0usize;
        for chunk in chunks {
            let end = chunk.row_offset + chunk.row_count;
            let start = next;
            while next < rows.len() && rows[next] < end {
                next += 1;
            }
            if next > start {
                touched += 1;
            }
            if next == rows.len() {
                break;
            }
        }
        if next < rows.len() {
            // rows past the zone map's coverage: one more chunk's worth
            touched += 1;
        }
        return touched;
    }
    let group = reader.row_group_size() as u64;
    if group == 0 {
        return 1;
    }
    let mut touched = 0usize;
    let mut last = None;
    for &row in rows {
        let chunk = row / group;
        if last != Some(chunk) {
            touched += 1;
            last = Some(chunk);
        }
    }
    touched
}

/// Condition shapes whose physical rebuild over the file's own docs columns
/// matches the scan branch's semantics exactly. Numeric comparisons carry
/// the scan side's type coercions for drift rows and regexes have no
/// physical form; both keep the fallback.
fn residual_supported_shape(condition: &Condition) -> bool {
    match condition {
        Condition::Equal(..)
        | Condition::NotEqual(..)
        | Condition::StrMatch(..)
        | Condition::Prefix(..)
        | Condition::Like(..)
        | Condition::In(..)
        | Condition::IsNull(_)
        | Condition::IsNotNull(_)
        | Condition::MatchAll(_)
        | Condition::FuzzyMatchAll(..)
        | Condition::All() => true,
        Condition::NumericCmp(..) | Condition::Regex(..) => false,
        Condition::Or(items) | Condition::And(items) => items.iter().all(residual_supported_shape),
        Condition::Not(inner) | Condition::NormalizedOr(inner) => residual_supported_shape(inner),
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}
