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

//! Leader side of the time bound for a top-N by `_timestamp` search.
//!
//! A follower answers `... WHERE <index condition> ORDER BY _timestamp LIMIT N`
//! by keeping the best N candidates of its own files and fetching those rows.
//! With several followers up to N rows are fetched on each of them although N
//! are returned in all. The leader stops that without any change to the
//! follower: it first runs the same search for `_timestamp` only (the probe;
//! no follower reads `_source` for it), takes the N-th timestamp of the merged
//! answer as the bound, and then runs the search itself with its time range
//! cut at the bound, rows at the bound included.
//!
//! The result never depends on the probe being right. The bounded search is
//! today's search over a shorter range. When it returns the full page, that
//! range held enough matching rows for the page, so no row outside it could
//! have been returned by the search over the whole range. When it returns
//! less, the search is run again over the whole range, as it runs today.

use std::{future::Future, sync::Arc, time::Duration};

use arrow::array::{Array, Int64Array, RecordBatch};
use config::{TIMESTAMP_COL_NAME, meta::inverted_index::IndexOptimizeMode};
use datafusion::{
    common::tree_node::TreeNode,
    config::ConfigOptions,
    physical_expr::LexOrdering,
    physical_optimizer::PhysicalOptimizerRule,
    physical_plan::{
        ExecutionPlan, ExecutionPlanProperties,
        expressions::Column,
        limit::GlobalLimitExec,
        projection::ProjectionExec,
        sorts::{sort::SortExec, sort_preserving_merge::SortPreservingMergeExec},
    },
};
use parking_lot::Mutex;
use sqlparser::{
    ast::{GroupByExpr, SetExpr, Statement, TableFactor},
    dialect::PostgreSqlDialect,
    parser::Parser,
};

use crate::{
    datafusion::{
        distributed_plan::{empty_exec::NewEmptyExec, remote_scan_exec::RemoteScanExec},
        optimizer::physical_optimizer::{
            index::{IndexRule, index_fields_of},
            index_optimizer::select::is_simple_select,
        },
    },
    index::IndexCondition,
    sql::{Sql, SqlMetadata},
};

/// What the leader read from its plan of a search that can take a time bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeBoundPlan {
    /// N: the rows a follower returns at most and the leader merges down to.
    pub limit: usize,
    /// `ORDER BY _timestamp ASC` (`true`) or `DESC`.
    pub ascend: bool,
    /// Rows the leader returns when the followers hold enough matching rows:
    /// N less the rows the leader skips (`from` offset).
    pub full_page: usize,
    /// The condition a follower takes out of its plan for the index.
    pub condition: IndexCondition,
    /// Columns the follower scan reads once the index has taken the condition.
    pub scan_columns: Vec<String>,
}

impl TimeBoundPlan {
    /// Whether `self`, read from the plan of the probe statement, is the probe
    /// of `search`: the same limit and order, the same condition for the
    /// index, no offset, and a scan of `_timestamp` alone.
    pub fn is_probe_of(&self, search: &TimeBoundPlan) -> bool {
        (self.limit, self.ascend, self.full_page) == (search.limit, search.ascend, search.limit)
            && self.condition == search.condition
            && self.scan_columns == [TIMESTAMP_COL_NAME]
    }
}

/// Reads the leader's physical plan and tells whether the search is a top-N by
/// `_timestamp` whose whole condition a follower answers from the index. `Err`
/// names the first thing that rules it out.
///
/// The leader part of the plan may only skip, limit and project the merged
/// rows of one remote scan. The follower part must be the shape a follower
/// recognizes as a simple select, with nothing in it that drops rows or
/// computes the sort key, and with a condition the follower's index rule
/// takes over completely.
pub fn analyze(plan: &Arc<dyn ExecutionPlan>) -> Result<TimeBoundPlan, &'static str> {
    let mut limits = Vec::new();
    let mut node = plan;
    let (limit, ascend, remote) = loop {
        if let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>() {
            let (limit, ascend) = timestamp_order(merge.expr(), merge.fetch())
                .ok_or("the leader does not merge by _timestamp alone with a limit")?;
            let remote = merge
                .input()
                .downcast_ref::<RemoteScanExec>()
                .ok_or("the leader does not merge one remote scan")?;
            break (limit, ascend, remote);
        }
        if let Some(global_limit) = node.downcast_ref::<GlobalLimitExec>() {
            limits.push((global_limit.skip(), global_limit.fetch()));
        } else if !matches!(node.name(), "ProjectionExec" | "CoalesceBatchesExec")
            || node.fetch().is_some()
        {
            return Err("the leader does more than skip, limit and project the merged rows");
        }
        let children = node.children();
        let [child] = children.as_slice() else {
            return Err("the leader does more than skip, limit and project the merged rows");
        };
        node = child;
    };
    // the page: what is left of the N merged rows after the leader's own
    // skips and limits, innermost first
    let mut full_page = limit;
    for (skip, fetch) in limits.into_iter().rev() {
        full_page = full_page.saturating_sub(skip);
        if let Some(fetch) = fetch {
            full_page = full_page.min(fetch);
        }
    }
    if full_page == 0 {
        return Err("the search returns no row");
    }
    if remote.index_optimize_mode().is_some() {
        return Err("the leader chose another index mode");
    }

    let children = remote.children();
    let [follower] = children.as_slice() else {
        return Err("the remote scan has no single input");
    };
    let follower = *follower;
    if follower.downcast_ref::<SortPreservingMergeExec>().is_none()
        || is_simple_select(Arc::clone(follower))
            != Some(IndexOptimizeMode::SimpleSelect(limit, ascend))
    {
        return Err("the follower plan is not the same top-N by _timestamp");
    }
    check_follower_operators(follower, true, limit, ascend)?;
    let scan = scan_of(follower).ok_or("the follower plan has no single stream scan")?;

    // what the follower's index rule makes of the plan
    let condition = Arc::new(Mutex::new(None));
    let rule = IndexRule::new(index_fields_of(&scan.full_schema()), condition.clone());
    let indexed = rule
        .optimize(Arc::clone(follower), &ConfigOptions::default())
        .map_err(|_| "the index rule rejects the follower plan")?;
    let condition = condition
        .lock()
        .take()
        .ok_or("the search has no index condition")?;
    if !rule.can_optimize() || condition.is_condition_all() {
        return Err("the index does not answer the whole condition");
    }
    if indexed
        .exists(|node| Ok(node.name() == "FilterExec"))
        .unwrap_or(true)
    {
        return Err("a filter stays in the follower plan");
    }
    let scan_columns = scan_of(&indexed)
        .ok_or("the follower plan has no single stream scan")?
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();

    Ok(TimeBoundPlan {
        limit,
        ascend,
        full_page,
        condition,
        scan_columns,
    })
}

/// `(N, ascending)` when `ordering` is the bare `_timestamp` column alone and
/// `fetch` is a positive N.
fn timestamp_order(ordering: &LexOrdering, fetch: Option<usize>) -> Option<(usize, bool)> {
    let fetch = fetch.filter(|fetch| *fetch > 0)?;
    if ordering.len() != 1 {
        return None;
    }
    let sort = ordering.first();
    let column = sort.expr.downcast_ref::<Column>()?;
    (column.name() == TIMESTAMP_COL_NAME).then_some((fetch, !sort.options.descending))
}

/// The follower plan may hold the merge at its root, the sort below it, the
/// condition, projections that pass `_timestamp` through unchanged, and the
/// scan. Anything else (limits, joins, aggregates, unions, a second merge)
/// could drop or reorder rows in a way the bound does not account for.
///
/// The planner pushes the limit of the merge into the condition when the scan
/// is already in search order (`FilterExec: ..., fetch=N`). Such a node still
/// keeps the best N rows of each partition, see [`keeps_the_best`].
fn check_follower_operators(
    node: &Arc<dyn ExecutionPlan>,
    is_root: bool,
    limit: usize,
    ascend: bool,
) -> Result<(), &'static str> {
    const SHAPE: &str = "the follower plan holds more than a sort, a condition and a scan";
    if let Some(sort) = node.downcast_ref::<SortExec>() {
        // the sort may carry the limit, never a smaller one
        let fetch = sort.fetch().unwrap_or(limit);
        if timestamp_order(sort.expr(), Some(fetch)) != Some((limit, ascend)) {
            return Err(SHAPE);
        }
    } else if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
        let computes_timestamp = projection.expr().iter().any(|item| {
            item.alias == TIMESTAMP_COL_NAME
                && item
                    .expr
                    .downcast_ref::<Column>()
                    .is_none_or(|column| column.name() != TIMESTAMP_COL_NAME)
        });
        if computes_timestamp || node.fetch().is_some() {
            return Err("the follower plan computes _timestamp");
        }
    } else {
        let allowed = match node.name() {
            "SortPreservingMergeExec" => is_root,
            "FilterExec" | "CoalesceBatchesExec" | "CooperativeExec" => {
                keeps_the_best(node, limit, ascend)
            }
            "NewEmptyExec" => node
                .downcast_ref::<NewEmptyExec>()
                .is_some_and(|scan| scan.limit().is_none()),
            _ => false,
        };
        if !allowed {
            return Err(SHAPE);
        }
    }
    let children = node.children();
    match children.as_slice() {
        [] => Ok(()),
        [child] => check_follower_operators(child, false, limit, ascend),
        _ => Err(SHAPE),
    }
}

/// Whether a node that passes rows on in the order they come keeps the best
/// `limit` rows of its input: it has no fetch, or its input is in search order
/// and the fetch is not below `limit`.
fn keeps_the_best(node: &Arc<dyn ExecutionPlan>, limit: usize, ascend: bool) -> bool {
    let Some(fetch) = node.fetch() else {
        return true;
    };
    let children = node.children();
    let in_search_order = children
        .first()
        .and_then(|input| input.output_ordering())
        .is_some_and(|ordering| {
            let sort = ordering.first();
            sort.options.descending != ascend
                && sort
                    .expr
                    .downcast_ref::<Column>()
                    .is_some_and(|column| column.name() == TIMESTAMP_COL_NAME)
        });
    fetch >= limit && in_search_order
}

fn scan_of(plan: &Arc<dyn ExecutionPlan>) -> Option<&NewEmptyExec> {
    let mut node = plan;
    loop {
        if let Some(scan) = node.downcast_ref::<NewEmptyExec>() {
            return Some(scan);
        }
        let children = node.children();
        let [child] = children.as_slice() else {
            return None;
        };
        node = child;
    }
}

/// The probe: the search `sql` with its select list replaced by `_timestamp`
/// and its order and limit written out (`ORDER BY _timestamp <dir> LIMIT
/// <limit>`). The stream and the condition are kept as they are, so a
/// follower derives the same index condition from it; the caller verifies
/// that on the probe's plan ([`analyze`]) before running it.
pub fn probe_sql(sql: &Sql, limit: usize, ascend: bool) -> Result<Sql, &'static str> {
    const SHAPE: &str = "the statement is not one plain SELECT over one stream";
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql.sql)
        .map_err(|_| "the statement does not parse")?;
    let (Some(Statement::Query(mut query)), true) = (statements.pop(), statements.is_empty())
    else {
        return Err(SHAPE);
    };
    if query.with.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return Err(SHAPE);
    }
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Err(SHAPE);
    };
    let one_stream = match select.from.as_slice() {
        [from] => {
            from.joins.is_empty() && matches!(from.relation, TableFactor::Table { args: None, .. })
        }
        _ => false,
    };
    let ungrouped = matches!(&select.group_by, GroupByExpr::Expressions(exprs, modifiers) if exprs.is_empty() && modifiers.is_empty());
    if !one_stream
        || !ungrouped
        || select.distinct.is_some()
        || select.top.is_some()
        || select.exclude.is_some()
        || select.into.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.connect_by.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || select.having.is_some()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
    {
        return Err(SHAPE);
    }

    // take the select list, the order and the limit of a parsed template
    let direction = if ascend { "ASC" } else { "DESC" };
    let template = format!(
        "SELECT {TIMESTAMP_COL_NAME} FROM t ORDER BY {TIMESTAMP_COL_NAME} {direction} LIMIT {limit}"
    );
    let template = Parser::parse_sql(&PostgreSqlDialect {}, &template)
        .ok()
        .and_then(|mut statements| statements.pop());
    let Some(Statement::Query(template)) = template else {
        return Err("the probe template does not parse");
    };
    let template = *template;
    let SetExpr::Select(template_select) = *template.body else {
        return Err("the probe template does not parse");
    };
    select.projection = template_select.projection;
    query.order_by = template.order_by;
    query.limit_clause = template.limit_clause;

    Ok(Sql {
        metadata: Arc::new(SqlMetadata {
            sql: Statement::Query(query).to_string(),
            limit: limit as i64,
            offset: 0,
            ..(*sql.metadata).clone()
        }),
        time_range: sql.time_range,
        sampling_config: None,
    })
}

/// The partitions the probe is sent to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbePartitions {
    /// Positions of the probed nodes in the node list of the search.
    pub nodes: Vec<usize>,
    /// The stored files of each probed node.
    pub file_ids: Vec<Vec<i64>>,
    /// The bloom versions laid out like `file_ids`; empty when the leader has
    /// none for the stream.
    pub bloom_vers: Vec<Vec<i64>>,
}

/// The partitions the probe is sent to: the querier-only nodes that hold
/// stored files, each with its stored files (positive ids) and nothing else.
///
/// Ingesters and write-ahead segments (negative ids) are left out: their rows
/// are scanned, not looked up, and the bound is valid whatever part of the
/// rows the probe sees. `None` when fewer than two nodes qualify, because one
/// follower already fetches no more than N rows.
pub fn probe_partitions(
    querier_only: &[bool],
    file_ids: &[Vec<i64>],
    bloom_vers: Option<&[Vec<i64>]>,
) -> Option<ProbePartitions> {
    if querier_only.len() != file_ids.len()
        || bloom_vers.is_some_and(|vers| {
            vers.len() != file_ids.len()
                || vers
                    .iter()
                    .zip(file_ids)
                    .any(|(vers, ids)| vers.len() != ids.len())
        })
    {
        return None;
    }
    let mut nodes = Vec::new();
    let mut probe_ids = Vec::new();
    let mut probe_vers = Vec::new();
    for (node, ids) in file_ids.iter().enumerate() {
        if !querier_only[node] {
            continue;
        }
        let stored = |position: &usize| ids[*position] > 0;
        let positions = (0..ids.len()).filter(stored).collect::<Vec<_>>();
        if positions.is_empty() {
            continue;
        }
        nodes.push(node);
        probe_ids.push(positions.iter().map(|position| ids[*position]).collect());
        if let Some(vers) = bloom_vers {
            probe_vers.push(
                positions
                    .iter()
                    .map(|position| vers[node][*position])
                    .collect(),
            );
        }
    }
    (nodes.len() >= 2).then_some(ProbePartitions {
        nodes,
        file_ids: probe_ids,
        bloom_vers: probe_vers,
    })
}

/// The bound from the probe's answer: the last of its timestamps in search
/// order when it holds exactly `limit` rows, `None` when it holds fewer (every
/// matching row is returned anyway, nothing can be spared). `Err` when the
/// answer is not `limit` or fewer non-null `_timestamp` values.
pub fn bound_of(
    batches: &[RecordBatch],
    limit: usize,
    ascend: bool,
) -> Result<Option<i64>, &'static str> {
    let mut rows = 0;
    let mut bound: Option<i64> = None;
    for batch in batches {
        let timestamps = batch
            .column_by_name(TIMESTAMP_COL_NAME)
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .ok_or("the probe answer has no _timestamp column")?;
        if timestamps.null_count() > 0 {
            return Err("the probe answer has a null _timestamp");
        }
        rows += timestamps.len();
        // the last row in search order is the largest ascending and the
        // smallest descending, whatever order the batches arrived in
        let last = if ascend {
            timestamps.values().iter().copied().max()
        } else {
            timestamps.values().iter().copied().min()
        };
        bound = match (bound, last) {
            (Some(bound), Some(last)) if ascend => Some(bound.max(last)),
            (Some(bound), Some(last)) => Some(bound.min(last)),
            (bound, last) => bound.or(last),
        };
    }
    match rows.cmp(&limit) {
        std::cmp::Ordering::Less => Ok(None),
        std::cmp::Ordering::Equal => Ok(bound),
        std::cmp::Ordering::Greater => Err("the probe answer has more rows than its limit"),
    }
}

/// The half-open range `[start, end)` cut at `bound`, rows at `bound`
/// included: ascending keeps `[start, bound + 1)`, descending `[bound, end)`.
/// `Ok(None)` when the cut removes nothing; `Err` when `bound` lies outside
/// the range, which no row of the search can.
pub fn narrow(
    range: (i64, i64),
    bound: i64,
    ascend: bool,
) -> Result<Option<(i64, i64)>, &'static str> {
    let (start, end) = range;
    if bound < start || bound >= end {
        return Err("the bound lies outside the time range of the search");
    }
    let narrowed = if ascend {
        (start, bound + 1)
    } else {
        (bound, end)
    };
    Ok((narrowed != range).then_some(narrowed))
}

/// How a search with a time bound plan ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The search ran over the narrowed range and returned the full page.
    Applied,
    /// The probe found fewer than N rows: every match is returned anyway.
    FewCandidates,
    /// The bound is the edge of the range already: nothing to cut.
    NoGain,
    /// A follower did not answer the probe completely.
    ProbePartial,
    /// The probe failed.
    ProbeFailed,
    /// The probe did not answer in time.
    ProbeTimeout,
    /// The probe's answer was not what was asked for.
    ProbeInvalid,
    /// The narrowed search returned less than the full page and the search
    /// was run again over the whole range.
    ShortPage,
}

impl Outcome {
    /// The `outcome` label of `query_time_bound_total`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Outcome::Applied => "applied",
            Outcome::FewCandidates => "few_candidates",
            Outcome::NoGain => "no_gain",
            Outcome::ProbePartial => "probe_partial",
            Outcome::ProbeFailed => "probe_failed",
            Outcome::ProbeTimeout => "probe_timeout",
            Outcome::ProbeInvalid => "probe_invalid",
            Outcome::ShortPage => "short_page",
        }
    }
}

/// What happened, for the leader's log line and counter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub outcome: Outcome,
    /// Rows the probe returned.
    pub probe_rows: usize,
    pub probe_took_ms: u128,
    /// The N-th timestamp, when the probe returned N rows.
    pub bound: Option<i64>,
    /// The range the search ran over, when it was narrowed.
    pub range: Option<(i64, i64)>,
    /// Why the probe was not used, when it failed or was invalid.
    pub reason: Option<String>,
}

/// The probe's answer.
pub struct ProbeAnswer {
    pub batches: Vec<RecordBatch>,
    /// A follower failed or was cut off; the answer may miss rows.
    pub partial: bool,
}

/// Which search the leader runs after the probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchPass {
    /// The search as it runs without a time bound.
    Whole,
    /// The search with its time range replaced by this one.
    Narrowed((i64, i64)),
    /// The search as it runs without a time bound, after the narrowed search
    /// returned less than the full page.
    WholeAfterShortPage,
}

/// The searches the leader can run. The driver ([`run`]) decides which.
pub trait TimeBoundPasses: Send {
    type Output: Send;
    type Error: std::fmt::Display + Send;

    /// Runs the probe.
    fn probe(&mut self) -> impl Future<Output = Result<ProbeAnswer, Self::Error>> + Send;

    /// Runs the search.
    fn search(
        &mut self,
        pass: SearchPass,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send;

    /// Rows a search returned.
    fn rows(output: &Self::Output) -> usize;
}

/// Runs the probe and then the search: over the narrowed range when the probe
/// gives a bound that cuts the range, over the whole range otherwise.
///
/// The probe is given `probe_timeout`; when it fails, times out or answers
/// partially the search runs as it does without a time bound, and the report
/// says so. An error of the search itself is returned as it is.
///
/// A narrowed search that returns the full page is the result: the narrowed
/// range then holds enough matching rows to fill the page, so every row the
/// search over the whole range could return lies in it. One that returns less
/// is discarded and the search runs again over the whole range.
pub async fn run<P: TimeBoundPasses>(
    passes: &mut P,
    plan: &TimeBoundPlan,
    range: (i64, i64),
    probe_timeout: Duration,
) -> Result<(P::Output, Report), P::Error> {
    let started = std::time::Instant::now();
    let probe = tokio::time::timeout(probe_timeout, passes.probe()).await;
    let mut report = Report {
        outcome: Outcome::ProbeFailed,
        probe_rows: 0,
        probe_took_ms: started.elapsed().as_millis(),
        bound: None,
        range: None,
        reason: None,
    };
    report.outcome = match probe {
        Err(_) => Outcome::ProbeTimeout,
        Ok(Err(e)) => {
            report.reason = Some(e.to_string());
            Outcome::ProbeFailed
        }
        Ok(Ok(answer)) => {
            report.probe_rows = answer.batches.iter().map(RecordBatch::num_rows).sum();
            let bound = bound_of(&answer.batches, plan.limit, plan.ascend);
            match bound {
                _ if answer.partial => Outcome::ProbePartial,
                Ok(None) => Outcome::FewCandidates,
                Ok(Some(bound)) => {
                    report.bound = Some(bound);
                    match narrow(range, bound, plan.ascend) {
                        Ok(Some(narrowed)) => {
                            report.range = Some(narrowed);
                            Outcome::Applied
                        }
                        Ok(None) => Outcome::NoGain,
                        Err(reason) => {
                            report.reason = Some(reason.to_string());
                            Outcome::ProbeInvalid
                        }
                    }
                }
                Err(reason) => {
                    report.reason = Some(reason.to_string());
                    Outcome::ProbeInvalid
                }
            }
        }
    };
    let Some(narrowed) = report.range else {
        let output = passes.search(SearchPass::Whole).await?;
        return Ok((output, report));
    };
    let output = passes.search(SearchPass::Narrowed(narrowed)).await?;
    if P::rows(&output) >= plan.full_page {
        return Ok((output, report));
    }
    report.outcome = Outcome::ShortPage;
    let output = passes.search(SearchPass::WholeAfterShortPage).await?;
    Ok((output, report))
}

#[cfg(test)]
#[path = "time_bound_tests.rs"]
mod tests;
