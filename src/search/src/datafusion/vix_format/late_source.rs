// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Predicate-first source materialization. The original FilterExec remains
//! authoritative. Never move a LIMIT or change the stored row order here.
//!
//! The pass reserves what it holds in the scan reservation (the DataFusion
//! pool), in this order:
//!
//! - the match vector, 4 bytes per budgeted match, before it is allocated;
//! - one decoded batch of the predicate columns at a time (at most `WINDOW_ROWS` rows, less when a
//!   stored chunk ends first): the batch as soon as the reader hands it over, and everything built
//!   from it (cast copies, the evaluator's filtered copies, Boolean masks) before it is built. The
//!   charge stands at the largest bound seen so far, so a later batch of that size is reserved
//!   before the reader decodes it;
//! - both roaring copies of the selection (this one and the scan's), before either is built, until
//!   the scan ends.
//!
//! `str_match_ignore_case` lowercases one value at a time into a transient
//! string: three times the longest value of the batch is reserved with it.
//!
//! Encoded IO payloads and reader-retained bytes keep their own charges
//! (`reserve_io`, `check_memory`). Decode scratch inside the reader is not
//! visible here, as in the streaming scan. A refused reservation ends the
//! pass and the file is read by the unchanged streaming scan.

use anyhow::Context;
use arrow::array::{AsArray, BooleanArray, GenericByteViewArray, types::ByteViewType};
use datafusion::{
    logical_expr::Operator,
    physical_expr::utils::{collect_columns, reassign_expr_columns},
    physical_plan::expressions as phys,
};

use super::*;
use crate::datafusion::udf::str_match_udf::{STR_MATCH_IGNORE_CASE_UDF, STR_MATCH_UDF};

const MAX_MATCHES: usize = 65_536;
const WINDOW_ROWS: u64 = 8192;
const MAX_EXPRESSION_NODES: usize = 128;

#[derive(Clone, Debug)]
pub(super) struct LateSourcePredicate {
    expr: Arc<dyn PhysicalExpr>,
    schema: SchemaRef,
    /// Expression nodes: each can hold one Boolean result per batch.
    nodes: usize,
    /// Filtered batch copies the evaluator can hold at once.
    filtered_copies: usize,
    /// A `str_match_ignore_case` call lowercases each value it tests.
    folds_case: bool,
}

/// Why a file keeps the unchanged streaming scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StreamingReason {
    /// More rows than a 32-bit row id addresses.
    RowCount,
    /// A stored type differs from the registry type outside the string
    /// family: the cast stays where the streaming scan applies it.
    TypeChange,
    /// A predicate column can hide in `_source` (no completeness proof).
    SourceDependent,
    /// More than 2 percent of the rows, or more than `MAX_MATCHES`, match.
    Broad,
    /// The pool refused bytes the pass needs.
    MemoryRefused,
}

#[derive(Debug)]
pub(super) enum LateSourceDecision {
    /// Exactly these rows match; read `_source` only for them.
    Selected(LateSelection),
    Streaming(StreamingReason),
}

pub(super) struct LateSelection {
    pub(super) rows: RowIdBitmap,
    /// Most pool bytes the pass held at one moment.
    pub(super) peak_reserved: usize,
    /// Keeps both roaring copies charged while the scan uses the selection.
    _charge: PassCharge,
}

impl fmt::Debug for LateSelection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LateSelection")
            .field("matched", &self.rows.matched())
            .field("peak_reserved", &self.peak_reserved)
            .finish()
    }
}

impl LateSourceDecision {
    /// Count the outcome on the scan's metrics and keep the selection.
    pub(super) fn record(self, operation: &CoreScanOperation) -> Option<LateSelection> {
        let count = |name: &'static str, value: usize| {
            MetricBuilder::new(&operation.metrics)
                .counter(name, operation.partition)
                .add(value);
        };
        match self {
            Self::Selected(selection) => {
                count("vix_late_source_selected_files", 1);
                count(
                    "vix_late_source_selected_rows",
                    usize::try_from(selection.rows.matched()).unwrap_or(usize::MAX),
                );
                count(
                    "vix_late_source_peak_reserved_bytes_sum",
                    selection.peak_reserved,
                );
                Some(selection)
            }
            Self::Streaming(reason) => {
                log::debug!(
                    "vix late source: {} keeps the streaming scan ({reason:?})",
                    operation.location
                );
                count(
                    if reason == StreamingReason::MemoryRefused {
                        "vix_late_source_memory_refused_files"
                    } else {
                        "vix_late_source_streaming_files"
                    },
                    1,
                );
                None
            }
        }
    }
}

/// The pool refused a reservation of the pass.
struct Refused;

/// A charge owned by the pass; empty when the scan has no pool.
struct PassCharge(#[allow(dead_code)] Option<Arc<CoreMemoryCharge>>);

/// Pool bytes of one pass. A scan without an owned pool charges nothing
/// here, as it charges nothing for its decoded batches.
struct PassMemory<'a> {
    operation: Option<&'a CoreScanOperation>,
    /// Stands at the largest batch bound seen so far.
    window: Option<Arc<CoreMemoryCharge>>,
    window_bytes: usize,
}

impl<'a> PassMemory<'a> {
    fn new(operation: Option<&'a CoreScanOperation>) -> Self {
        Self {
            operation: operation.filter(|operation| operation.reservation.lock().is_some()),
            window: None,
            window_bytes: 0,
        }
    }

    fn charged(&self) -> bool {
        self.operation.is_some()
    }

    fn reserve(&self, bytes: usize) -> std::result::Result<PassCharge, Refused> {
        match self.operation {
            Some(operation) => operation
                .reserve(bytes)
                .map(|charge| PassCharge(Some(charge)))
                .map_err(|_| Refused),
            None => Ok(PassCharge(None)),
        }
    }

    /// Raise the standing window charge to `bytes`.
    fn hold_window(&mut self, bytes: usize) -> std::result::Result<(), Refused> {
        let Some(operation) = self.operation else {
            return Ok(());
        };
        if bytes <= self.window_bytes {
            return Ok(());
        }
        let grown = match self.window.take() {
            Some(charge) => operation.settle(charge, bytes),
            None => operation.reserve(bytes),
        };
        match grown {
            Ok(charge) => {
                self.window = Some(charge);
                self.window_bytes = bytes;
                Ok(())
            }
            // The failed growth dropped the standing charge with it.
            Err(_) => Err(Refused),
        }
    }

    fn release_window(&mut self) {
        self.window = None;
    }
}

/// Bytes of one roaring bitmap of `matched` ids below `rows`, including
/// its construction: 16 bytes per value cover the array, bitmap or run
/// store next to the buffer it replaces, 256 bytes each occupied 16-bit
/// container with its vector growth, 2048 the 32-bit partition node. The
/// scan clones the bitmap into a treemap, hence two.
pub(super) fn selection_bytes(matched: usize, rows: u64) -> usize {
    let containers = usize::try_from(rows.div_ceil(1 << 16))
        .unwrap_or(usize::MAX)
        .min(matched);
    matched
        .saturating_mul(16)
        .saturating_add(containers.saturating_mul(256))
        .saturating_add(2048)
        .saturating_mul(2)
}

/// Total and longest value length of a view array's valid rows.
fn view_value_bytes<T: ByteViewType + ?Sized>(array: &GenericByteViewArray<T>) -> (usize, usize) {
    let length = |view: &u128| *view as u32 as usize;
    let fold = |(total, longest): (usize, usize), length: usize| {
        (total.saturating_add(length), longest.max(length))
    };
    match array.nulls().filter(|nulls| nulls.null_count() > 0) {
        None => array.views().iter().map(length).fold((0, 0), fold),
        Some(nulls) => array
            .views()
            .iter()
            .zip(nulls.iter())
            .map(|(view, valid)| if valid { length(view) } else { 0 })
            .fold((0, 0), fold),
    }
}

/// What rewriting every column of `batch` can allocate, and its longest
/// value. A view array shares one backing between repeated (dictionary)
/// values; a cast to offsets writes each row's value out, so the bound is
/// the sum of the value lengths, not the backing size.
fn rewrite_bound(batch: &RecordBatch) -> (usize, usize) {
    batch
        .columns()
        .iter()
        .fold((0usize, 0usize), |(bytes, longest), column| {
            let rows = column.len();
            let (values, value) = match column.data_type() {
                DataType::Utf8View => view_value_bytes(column.as_string_view()),
                DataType::BinaryView => view_value_bytes(column.as_binary_view()),
                _ => {
                    let size = column.get_array_memory_size();
                    (size, size)
                }
            };
            (
                bytes
                    .saturating_add(values)
                    // views or offsets, then validity
                    .saturating_add(rows.saturating_add(1).saturating_mul(16))
                    .saturating_add(rows.div_ceil(8) + 64),
                longest.max(value),
            )
        })
}

impl LateSourcePredicate {
    pub(super) fn expression(&self) -> &Arc<dyn PhysicalExpr> {
        &self.expr
    }

    pub(super) fn try_new(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Option<Self>> {
        let mut remaining = MAX_EXPRESSION_NODES;
        let mut folds_case = false;
        if !supported(expr, schema, &mut remaining, &mut folds_case) {
            return Ok(None);
        }
        let columns = collect_columns(expr);
        if columns.is_empty() || columns.len() > 32 {
            return Ok(None);
        }
        let mut indices = Vec::with_capacity(columns.len());
        for column in columns {
            if matches!(
                column.name(),
                SOURCE_COL_NAME | config::ORIGINAL_DATA_COL_NAME
            ) {
                return Ok(None);
            }
            indices.push(schema.index_of(column.name())?);
        }
        indices.sort_unstable();
        indices.dedup();
        let schema = Arc::new(schema.project(&indices)?);
        let filtered_copies = filtered_copies(expr, false);
        let expr = reassign_expr_columns(Arc::clone(expr), &schema)?;
        Ok(Some(Self {
            expr,
            schema,
            nodes: MAX_EXPRESSION_NODES - remaining,
            filtered_copies,
            folds_case,
        }))
    }

    /// Pool bytes the pass needs for one decoded batch of `decoded` bytes
    /// until its matches are recorded.
    fn batch_bound(
        &self,
        plan: &LogicalProjectionPlan,
        batch: &RecordBatch,
        decoded: usize,
    ) -> usize {
        let rows = batch.num_rows();
        // values and validity of one Boolean result, 64-byte aligned
        let mask = 2 * rows.div_ceil(8) + 128;
        let (rewritten, longest) = rewrite_bound(batch);
        // The lowercased copy of one value: at most 1.5 times its bytes,
        // in a buffer that doubles once, next to the buffer it replaces.
        let folded = if self.folds_case {
            longest.saturating_mul(3)
        } else {
            0
        };
        // A string-family cast is the only projection that copies values.
        let cast = if plan.copies_values { rewritten } else { 0 };
        // A column proven absent becomes a typed all-NULL array.
        let absent = plan
            .exprs
            .iter()
            .filter(|expr| expr.is::<Literal>())
            .count()
            .saturating_mul(rows.saturating_mul(32).saturating_add(mask));
        // AND/OR evaluate one side on a filtered copy of the projected rows.
        let filtered = self
            .filtered_copies
            .saturating_mul(decoded.max(rewritten).saturating_add(absent));
        decoded
            .saturating_add(cast)
            .saturating_add(absent)
            .saturating_add(filtered)
            .saturating_add(folded)
            .saturating_add(self.nodes.saturating_mul(mask))
    }

    /// Run the pass over `docs`. Errors and cancellation are never
    /// swallowed; a pool refusal is a decision, not an error.
    pub(super) fn select(
        &self,
        docs: &VixDocs,
        operation: Option<&CoreScanOperation>,
    ) -> anyhow::Result<LateSourceDecision> {
        self.select_capped(docs, operation, MAX_MATCHES)
    }

    pub(super) fn select_capped(
        &self,
        docs: &VixDocs,
        operation: Option<&CoreScanOperation>,
        max_matches: usize,
    ) -> anyhow::Result<LateSourceDecision> {
        use LateSourceDecision::Streaming;
        vortex_index::check_read_cancelled()?;
        if docs.row_count() > u32::MAX as u64 {
            return Ok(Streaming(StreamingReason::RowCount));
        }
        // A registry cast can fail on a row outside the timestamp window.
        // Do not introduce that failure by evaluating the cast earlier.
        if self.schema.fields().iter().any(|field| {
            docs.schema()
                .field_with_name(field.name())
                .is_ok_and(|stored| {
                    stored.data_type() != field.data_type()
                        && !(is_string(stored.data_type()) && is_string(field.data_type()))
                })
        }) {
            return Ok(Streaming(StreamingReason::TypeChange));
        }
        let plan = LogicalProjectionPlan::new(docs, &self.schema)?;
        if plan.physical_projection.iter().any(|name| {
            matches!(
                name.as_str(),
                SOURCE_COL_NAME | config::ORIGINAL_DATA_COL_NAME
            )
        }) {
            // Incomplete legacy files can hide a predicate column in _source.
            return Ok(Streaming(StreamingReason::SourceDependent));
        }
        let mut memory = PassMemory::new(operation);
        let budget = (docs.row_count() / 50).min(max_matches as u64) as usize;
        let matches_bytes = budget.saturating_mul(std::mem::size_of::<u32>());
        let Ok(matches_charge) = memory.reserve(matches_bytes) else {
            return Ok(Streaming(StreamingReason::MemoryRefused));
        };
        let mut matches = Vec::with_capacity(budget);
        // Set when the pass ends early; the reader call then returns the
        // callback's error, which carries no information of its own.
        let mut stopped = None;
        for start in (0..docs.row_count()).step_by(WINDOW_ROWS as usize) {
            vortex_index::check_read_cancelled()?;
            let mut row = start;
            let read = docs.scan_docs_row_range(
                Some(&plan.physical_projection),
                start..(start + WINDOW_ROWS).min(docs.row_count()),
                &mut |batch| {
                    vortex_index::check_read_cancelled()?;
                    // Everything the batch keeps alive, not only the bytes
                    // its rows reference: a dictionary or a decompressed
                    // frame can back far fewer rows than it holds.
                    let decoded = batch
                        .get_array_memory_size()
                        .max(batch_slice_memory_size(&batch)?);
                    if memory
                        .hold_window(self.batch_bound(&plan, &batch, decoded))
                        .is_err()
                    {
                        stopped = Some(StreamingReason::MemoryRefused);
                        anyhow::bail!("late-source pass stopped");
                    }
                    let batch = plan.project(&batch)?;
                    let mask = self
                        .expr
                        .evaluate(&batch)
                        .context("evaluate late-source predicate")?
                        .into_array(batch.num_rows())?;
                    let mask = mask
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or_else(|| anyhow::anyhow!("late-source predicate is not Boolean"))?;
                    for index in 0..mask.len() {
                        if mask.is_valid(index) && mask.value(index) {
                            if matches.len() == budget {
                                stopped = Some(StreamingReason::Broad);
                                anyhow::bail!("late-source pass stopped");
                            }
                            matches.push((row + index as u64) as u32);
                        }
                    }
                    row += batch.num_rows() as u64;
                    Ok(())
                },
            );
            if let Some(reason) = stopped {
                return Ok(Streaming(reason));
            }
            if let Err(error) = read {
                // The reader's own charges (IO payloads, retained bytes)
                // were refused: the pass gives up, the scan decides.
                if memory.charged() && is_pool_refusal(&error) {
                    return Ok(Streaming(StreamingReason::MemoryRefused));
                }
                return Err(error.context("read late-source predicate columns"));
            }
        }
        let window_bytes = memory.window_bytes;
        memory.release_window();
        let selection_bytes = selection_bytes(matches.len(), docs.row_count());
        let Ok(selection_charge) = memory.reserve(selection_bytes) else {
            return Ok(Streaming(StreamingReason::MemoryRefused));
        };
        let rows = RowIdBitmap::from_row_ids(docs.row_count() as usize, matches);
        drop(matches_charge);
        Ok(LateSourceDecision::Selected(LateSelection {
            rows,
            peak_reserved: if memory.charged() {
                matches_bytes.saturating_add(window_bytes.max(selection_bytes))
            } else {
                0
            },
            _charge: selection_charge,
        }))
    }
}

/// Whether `error` is a refused pool reservation, however it is wrapped.
fn is_pool_refusal(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<DataFusionError>(),
            Some(DataFusionError::ResourcesExhausted(_))
        )
    })
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Filtered copies of the projected rows the evaluator can hold at once.
/// An AND chain is evaluated flat over one filtered batch and, while it is
/// narrowed again, the batch it replaces; an OR evaluates its right side on
/// one filtered batch.
fn filtered_copies(expr: &Arc<dyn PhysicalExpr>, in_and: bool) -> usize {
    let children = |in_and: bool| {
        expr.children()
            .iter()
            .map(|child| filtered_copies(child, in_and))
            .max()
            .unwrap_or(0)
    };
    match expr
        .downcast_ref::<phys::BinaryExpr>()
        .map(|binary| binary.op())
    {
        Some(Operator::And) => children(true) + if in_and { 0 } else { 2 },
        Some(Operator::Or) => children(false) + 1,
        _ => children(false),
    }
}

/// `str_match(column, 'needle')` or `str_match_ignore_case(column, 'needle')`
/// over a string column and a non-null string literal: the only shape in
/// which the function cannot fail, whatever the rows. Returns whether the
/// call folds case.
fn str_match_call(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<bool> {
    let call = expr.downcast_ref::<ScalarFunctionExpr>()?;
    let folds_case = if *call.fun() == *STR_MATCH_UDF {
        false
    } else if *call.fun() == *STR_MATCH_IGNORE_CASE_UDF {
        true
    } else {
        return None;
    };
    let [haystack, needle] = call.args() else {
        return None;
    };
    let haystack = haystack.downcast_ref::<Column>()?;
    let needle = needle.downcast_ref::<Literal>()?;
    (schema
        .field_with_name(haystack.name())
        .is_ok_and(|field| is_string(field.data_type()))
        && matches!(
            needle.value(),
            ScalarValue::Utf8(Some(_))
                | ScalarValue::Utf8View(Some(_))
                | ScalarValue::LargeUtf8(Some(_))
        ))
    .then_some(folds_case)
}

// An allowlist prevents volatile UDFs, casts and arithmetic errors from being
// evaluated on rows that an upstream filter would otherwise discard. LIKE
// disjunctions are the existing match_all fallback, not a new token matcher.
fn supported(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    remaining: &mut usize,
    folds_case: &mut bool,
) -> bool {
    if *remaining == 0 {
        return false;
    }
    *remaining -= 1;
    let known = if let Some(folds) = str_match_call(expr, schema) {
        *folds_case |= folds;
        true
    } else if let Some(binary) = expr.downcast_ref::<phys::BinaryExpr>() {
        matches!(
            binary.op(),
            Operator::And
                | Operator::Or
                | Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        )
    } else {
        expr.downcast_ref::<Column>().is_some()
            || expr.downcast_ref::<Literal>().is_some()
            || expr.downcast_ref::<phys::LikeExpr>().is_some()
            || expr.downcast_ref::<phys::InListExpr>().is_some()
            || expr.downcast_ref::<phys::IsNullExpr>().is_some()
            || expr.downcast_ref::<phys::IsNotNullExpr>().is_some()
            || expr.downcast_ref::<phys::NotExpr>().is_some()
    };
    known
        && expr
            .children()
            .iter()
            .all(|child| supported(child, schema, remaining, folds_case))
}

#[cfg(test)]
mod expression_visit_tests {
    use datafusion::{
        common::tree_node::{TreeNode, TreeNodeRecursion},
        execution::object_store::ObjectStoreUrl,
        physical_expr::expressions::{DynamicFilterPhysicalExpr, col, lit},
        physical_plan::execution_plan::plan_contains_expression_id,
    };

    use super::*;

    #[test]
    fn apply_expressions_reports_projection_and_late_dynamic_predicate() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("projected", DataType::Int64, false),
            Field::new("predicate_only", DataType::Int64, false),
        ]));
        let column = col("predicate_only", &schema)?;
        let dynamic: Arc<dyn PhysicalExpr> =
            Arc::new(DynamicFilterPhysicalExpr::new(vec![column], lit(true)));
        let id = dynamic.expression_id().expect("dynamic filter has an id");
        let mut source = VixCoreSource::new(TableSchema::from(Arc::clone(&schema)), None);
        // Any retained expression must be visible, including dynamic filters.
        // try_new currently declines dynamic inputs; inject one to pin the
        // traversal contract independently of the predicate admission policy.
        source.late_source_predicate = Some(LateSourcePredicate {
            expr: dynamic,
            schema: Arc::clone(&schema),
            nodes: 1,
            filtered_copies: 0,
            folds_case: false,
        });
        let mut columns = Vec::new();
        source.apply_expressions(&mut |root| {
            root.apply(|expr| {
                if let Some(column) = expr.downcast_ref::<Column>() {
                    columns.push(column.name().to_string());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        assert!(columns.iter().any(|name| name == "projected"));
        assert!(
            columns
                .iter()
                .filter(|name| *name == "predicate_only")
                .count()
                >= 2
        );
        assert_eq!(
            source.apply_expressions(&mut |_| Ok(TreeNodeRecursion::Stop))?,
            TreeNodeRecursion::Stop
        );
        let conf = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
            .build();
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(conf);
        assert!(plan_contains_expression_id(&plan, id)?);
        Ok(())
    }

    #[test]
    fn filtered_copies_follow_the_evaluator_shape() -> Result<()> {
        use datafusion::physical_plan::expressions::{BinaryExpr, IsNullExpr};
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
        let leaf =
            || -> Arc<dyn PhysicalExpr> { Arc::new(IsNullExpr::new(col("a", &schema).unwrap())) };
        let binary = |left, op, right| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(left, op, right))
        };
        assert_eq!(filtered_copies(&leaf(), false), 0);
        // a flat AND chain narrows one batch, whatever its length
        let chain = binary(binary(leaf(), Operator::And, leaf()), Operator::And, leaf());
        assert_eq!(filtered_copies(&chain, false), 2);
        // every OR level can hold its own filtered right side
        let nested = binary(leaf(), Operator::Or, binary(leaf(), Operator::Or, leaf()));
        assert_eq!(filtered_copies(&nested, false), 2);
        let mixed = binary(leaf(), Operator::And, nested);
        assert_eq!(filtered_copies(&mixed, false), 4);
        Ok(())
    }

    #[test]
    fn str_match_is_accepted_only_where_it_cannot_fail() -> Result<()> {
        use datafusion::{config::ConfigOptions, logical_expr::ScalarUDF};
        let schema = Schema::new(vec![
            Field::new("number", DataType::Int64, true),
            Field::new("text", DataType::Utf8View, true),
            Field::new(SOURCE_COL_NAME, DataType::Utf8View, true),
        ]);
        let call = |udf: &ScalarUDF, args: Vec<Arc<dyn PhysicalExpr>>| -> Arc<dyn PhysicalExpr> {
            Arc::new(ScalarFunctionExpr::new(
                udf.name(),
                Arc::new(udf.clone()),
                args,
                Arc::new(Field::new(udf.name(), DataType::Boolean, true)),
                Arc::new(ConfigOptions::default()),
            ))
        };
        let text = || col("text", &schema).unwrap();
        let needle = || lit("needle");
        let folds = |expr: &Arc<dyn PhysicalExpr>| -> Option<bool> {
            LateSourcePredicate::try_new(expr, &schema)
                .unwrap()
                .map(|predicate| predicate.folds_case)
        };
        assert_eq!(
            folds(&call(&STR_MATCH_UDF, vec![text(), needle()])),
            Some(false)
        );
        assert_eq!(
            folds(&call(&STR_MATCH_IGNORE_CASE_UDF, vec![text(), needle()])),
            Some(true)
        );
        for view in [
            ScalarValue::Utf8View(Some("needle".into())),
            ScalarValue::LargeUtf8(Some("needle".into())),
        ] {
            assert_eq!(
                folds(&call(&STR_MATCH_UDF, vec![text(), lit(view)])),
                Some(false)
            );
        }
        // one folding call anywhere makes the predicate fold
        let either: Arc<dyn PhysicalExpr> = Arc::new(phys::BinaryExpr::new(
            call(&STR_MATCH_UDF, vec![text(), needle()]),
            Operator::Or,
            Arc::new(phys::NotExpr::new(call(
                &STR_MATCH_IGNORE_CASE_UDF,
                vec![text(), needle()],
            ))),
        ));
        assert_eq!(folds(&either), Some(true));

        // a NULL needle, a needle or a haystack that is not what it must be,
        // and a wrong argument count are errors of the function
        let rejected: Vec<Arc<dyn PhysicalExpr>> = vec![
            call(&STR_MATCH_UDF, vec![text(), lit(ScalarValue::Utf8(None))]),
            call(&STR_MATCH_UDF, vec![text(), lit(7i64)]),
            call(&STR_MATCH_UDF, vec![text(), text()]),
            call(&STR_MATCH_UDF, vec![needle(), needle()]),
            call(&STR_MATCH_UDF, vec![col("number", &schema)?, needle()]),
            call(&STR_MATCH_IGNORE_CASE_UDF, vec![text()]),
            call(&STR_MATCH_UDF, vec![text(), needle(), needle()]),
            // the record itself is never a predicate column of the pass
            call(
                &STR_MATCH_UDF,
                vec![col(SOURCE_COL_NAME, &schema)?, needle()],
            ),
            // any other function stays out
            call(
                &datafusion::functions::string::contains(),
                vec![text(), needle()],
            ),
        ];
        for expr in &rejected {
            assert_eq!(folds(expr), None, "{expr}");
        }
        Ok(())
    }

    #[test]
    fn selection_bytes_follow_matches_and_containers() {
        assert_eq!(selection_bytes(0, 10_000), 2 * 2048);
        // ten ids of a 10,000-row file share one container
        assert_eq!(selection_bytes(10, 10_000), 2 * (160 + 256 + 2048));
        // sparse ids of a large file occupy one container each at most
        assert_eq!(
            selection_bytes(100, 100 << 16),
            2 * (1600 + 100 * 256 + 2048)
        );
        assert_eq!(
            selection_bytes(65_536, 1 << 20),
            2 * (65_536 * 16 + 16 * 256 + 2048)
        );
    }
}
