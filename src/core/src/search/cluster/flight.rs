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

use std::{
    sync::{Arc, atomic::Ordering},
    time::Instant,
};

use arrow::array::RecordBatch;
use async_recursion::async_recursion;
use config::{
    cluster::LOCAL_NODE,
    datafusion::request::Request,
    get_config,
    meta::{
        cluster::{IntoArcVec, Node, Role, RoleGroup},
        search::{ScanStats, SearchEventType},
        sql::TableReferenceExt,
        stream::{QueryPartitionStrategy, StreamType},
    },
    metrics,
    utils::{json, time::now_micros, took_watcher::TookWatcher},
};
use datafusion::{
    common::TableReference,
    physical_plan::{ExecutionPlan, visit_execution_plan},
    prelude::SessionContext,
};
use hashbrown::{HashMap, HashSet};
use infra::{
    cluster,
    errors::{Error, ErrorCodes, Result},
    file_list::FileId,
    runtime::DATAFUSION_RUNTIME,
};
use itertools::Itertools;
use parking_lot::Mutex;
use tracing::{Instrument, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;
#[cfg(feature = "enterprise")]
use {
    crate::service::search::SEARCH_SERVER,
    o2_enterprise::enterprise::common::config::get_config as get_o2_config,
    o2_enterprise::enterprise::search::{WorkGroup, admission},
};

use crate::service::{
    db::enrichment_table,
    search::{
        SearchResult,
        datafusion::{
            context::{SearchContextBuilder, register_table},
            distributed_plan::time_bound::{self, ProbeAnswer, SearchPass, TimeBoundPasses},
            optimizer::{
                context::{
                    PhysicalOptimizerContext, RemoteScanContext, StreamingAggregationContext,
                },
                create_physical_plan,
            },
            plan_metrics::get_peak_memory_from_ctx,
        },
        inspector::{SearchInspectorFieldsBuilder, search_inspector_fields},
        sql::Sql,
        utils::{ScanStatsVisitor, check_query_default_limit_exceeded},
    },
};

#[async_recursion]
#[tracing::instrument(
    name = "service:search:flight:leader",
    skip_all,
    fields(org_id = req.org_id)
)]
pub async fn search(trace_id: &str, sql: Arc<Sql>, mut req: Request) -> Result<SearchResult> {
    let mut took_watch = TookWatcher::new();
    let cfg = get_config();
    log::info!("[trace_id {trace_id}] flight->search: start {sql}");

    let timeout = if req.timeout > 0 {
        req.timeout as u64
    } else {
        cfg.limit.query_timeout
    };
    req.timeout = timeout as _;

    if sql
        .schemas
        .iter()
        .any(|(_, schema)| schema.schema().fields().is_empty())
    {
        return Ok((vec![], ScanStats::new(), 0, false, "".to_string()));
    }

    // 1. get file id list
    let (file_id_list, segment_shortfalls) = get_file_id_lists(
        trace_id,
        &sql.org_id,
        sql.stream_type,
        &sql.stream_names,
        sql.time_range,
    )
    .await?;
    let file_id_list_vec = file_id_list.values().flatten().collect::<Vec<_>>();
    let file_id_list_num = file_id_list_vec.len();
    let file_id_list_records = file_id_list_vec.iter().map(|v| v.records).sum::<i64>();
    let file_id_list_took = took_watch.record_split("get_file_list").as_millis() as usize;
    log::info!(
        "{}",
        search_inspector_fields(
            format!(
                "[trace_id {trace_id}] flight->search: get file_list time_range: {:?}, files: {}, records: {}, took: {} ms",
                sql.time_range, file_id_list_num, file_id_list_records, file_id_list_took,
            ),
            SearchInspectorFieldsBuilder::new()
                .trace_id(trace_id.to_string())
                .node_name(LOCAL_NODE.name.clone())
                .component("flight:leader get file id".to_string())
                .search_role("leader".to_string())
                .duration(file_id_list_took)
                .desc(format!(
                    "get files {file_id_list_num} ids, records {file_id_list_records}"
                ))
                .build()
        )
    );

    #[cfg(feature = "enterprise")]
    let scan_stats = ScanStats {
        files: file_id_list_num as i64,
        original_size: file_id_list_vec.iter().map(|v| v.original_size).sum(),
        file_list_took: file_id_list_took as i64,
        ..Default::default()
    };

    // Compute stream_key once — used for both work group prediction and slot
    // node selection so both see the same node set.
    let stream_key = sql.get_first_stream_key();

    // 3. get nodes
    let is_local_mode = req.local_mode.unwrap_or_default();
    let role_group = if is_local_mode {
        None
    } else {
        req.search_event_type
            .as_ref()
            .map(|v| {
                SearchEventType::try_from(v.as_str())
                    .ok()
                    .map(RoleGroup::from)
            })
            .unwrap_or(Some(RoleGroup::Interactive))
    };
    let mut nodes =
        get_online_querier_nodes(trace_id, &sql.org_id, &stream_key, role_group).await?;

    // local mode, only use local node as querier node
    if is_local_mode {
        if LOCAL_NODE.is_querier() {
            nodes.retain(|n| n.name.eq(&LOCAL_NODE.name));
        } else {
            nodes = nodes
                .into_iter()
                .filter(|n| n.is_querier())
                .take(1)
                .collect();
        }
    }

    let querier_num = nodes.iter().filter(|node| node.is_querier()).count();
    if querier_num == 0 {
        log::error!("no querier node online");
        return Err(Error::Message("no querier node online".to_string()));
    }

    log::info!(
        "{}",
        search_inspector_fields(
            format!(
                "[trace_id {trace_id}] flight->search: get nodes num: {}, querier num: {}",
                nodes.len(),
                querier_num,
            ),
            SearchInspectorFieldsBuilder::new()
                .trace_id(trace_id.to_string())
                .node_name(LOCAL_NODE.name.clone())
                .component("flight:leader get nodes".to_string())
                .search_role("leader".to_string())
                .duration(took_watch.record_split("get_nodes").as_millis() as usize)
                .desc(format!(
                    "get nodes num: {}, querier num: {}",
                    nodes.len(),
                    querier_num
                ))
                .build()
        )
    );

    // 4. Wait in DB search queue (org/user concurrency check)
    metrics::QUERY_PENDING_NUMS
        .with_label_values(&[&req.org_id])
        .inc();

    let _lock = match crate::service::search::work_group::acquire_work_group_lock(
        trace_id,
        &req,
        &mut took_watch,
        "logs",
        &nodes,
        &file_id_list_vec,
    )
    .await
    {
        Ok(lock) => lock,
        Err(e) => {
            // OSS admission rejection (429) returns without touching the
            // pending gauge; balance the increment above here. Enterprise
            // rejection paths decrement it internally already.
            #[cfg(not(feature = "enterprise"))]
            metrics::QUERY_PENDING_NUMS
                .with_label_values(&[&req.org_id])
                .dec();
            return Err(e);
        }
    };
    let mut _took_wait = _lock.took_wait;

    let work_group_str = _lock.work_group_str.clone();
    #[cfg(feature = "enterprise")]
    let work_group = _lock.work_group.clone().unwrap_or(WorkGroup::Short);

    // add work_group
    req.add_work_group(Some(work_group_str));

    // 5a. Node-level slot admission (enterprise, O2_WORK_GROUP_SLOT_ENABLED=true).
    //     Reuses stream_key so select_nodes picks the same node set as predict().
    #[cfg(feature = "enterprise")]
    let _node_slot_guard = {
        if get_o2_config().work_group.max_nodes_per_query > 0 {
            let start_time = std::time::Instant::now();
            let elapsed_ms = took_watch.total_millis();
            let remaining_ms = (timeout * 1000).saturating_sub(elapsed_ms);
            let guard = Some(
                admission::acquire_node_slots(trace_id, &nodes, &work_group, remaining_ms).await?,
            );
            let took_wait = start_time.elapsed().as_millis() as usize;
            _took_wait += took_wait;
            log::info!(
                "[trace_id {trace_id}] flight->search: wait in node slot queue took: {took_wait} ms"
            );
            guard
        } else {
            None
        }
    };
    log::info!("[trace_id {trace_id}] flight->search: total wait in queue took: {_took_wait} ms");

    // Move metric updates to here, after all admission stages complete.
    // A request blocked on slot budget should not be counted as "running".
    metrics::QUERY_PENDING_NUMS
        .with_label_values(&[&sql.org_id])
        .dec();
    // OSS: the running gauge is owned by the AdmissionGuard (inc on admit,
    // dec on drop — leak-proof across error/timeout/disconnect exits)
    #[cfg(feature = "enterprise")]
    metrics::QUERY_RUNNING_NUMS
        .with_label_values(&[&sql.org_id])
        .inc();

    // 5. partition file list
    let bloom_vers_by_id = bloom_vers_by_table(&file_id_list);
    let partitioned_file_lists = partition_file_lists(file_id_list, &nodes, role_group).await?;
    let partitioned_bloom_vers = partition_bloom_vers(&partitioned_file_lists, &bloom_vers_by_id);
    drop(bloom_vers_by_id);
    let mut need_ingesters = 0;
    let mut need_queriers = 0;
    for (i, node) in nodes.iter().enumerate() {
        if node.is_ingester() {
            need_ingesters += 1;
            continue;
        }
        if node.is_querier()
            && partitioned_file_lists
                .values()
                .any(|v| v.get(i).map(|v| !v.is_empty()).unwrap_or_default())
        {
            need_queriers += 1;
        }
    }
    log::info!(
        "[trace_id {trace_id}] flight->search: get files num: {file_id_list_num}, need ingester num: {need_ingesters}, need querier num: {need_queriers}",
    );

    #[cfg(feature = "enterprise")]
    SEARCH_SERVER.add_file_stats(trace_id, &scan_stats).await;

    #[cfg(feature = "enterprise")]
    let (abort_sender, abort_receiver) = tokio::sync::oneshot::channel();
    #[cfg(feature = "enterprise")]
    if SEARCH_SERVER
        .insert_sender(trace_id, abort_sender, true)
        .await
        .is_err()
    {
        log::info!(
            "[trace_id {trace_id}] flight->search: search canceled before call flight->search"
        );
        return Err(Error::ErrorCode(
            infra::errors::ErrorCodes::SearchCancelQuery(format!(
                "[trace_id {trace_id}] flight->search: search canceled before call flight->search"
            )),
        ));
    }
    // OSS: register with the abort registry so the query_manager cancel API
    // and the client-disconnect stream guard can stop this query. The RAII
    // registration deregisters on every exit path.
    #[cfg(not(feature = "enterprise"))]
    let (_abort_registration, abort_receiver) = crate::service::search::cancel::register(trace_id);

    let trace_stream_name = json::to_string(
        &sql.stream_names
            .iter()
            .map(|s| (s.get_stream_type(sql.stream_type), s.stream_name()))
            .collect_vec(),
    )
    .unwrap();
    let datafusion_span = info_span!(
        "service:search:flight:datafusion",
        org_id = sql.org_id,
        stream_name = trace_stream_name,
        stream_type = sql.stream_type.to_string(),
    );

    let trace_id_move = trace_id.to_string();
    // Abort-on-drop: if THIS future is dropped (client disconnect or
    // cancel propagated from the handler), the datafusion task aborts,
    // its follower flight streams drop, and the followers cancel — a
    // bare JoinHandle would detach and burn the whole query to completion.
    let mut query_task = crate::service::search::utils::AbortOnDrop::new(
        DATAFUSION_RUNTIME.spawn(async move {
            run_datafusion(
                trace_id_move,
                req,
                sql,
                nodes,
                partitioned_file_lists,
                partitioned_bloom_vers,
            )
            .instrument(datafusion_span)
            .await
        }),
        trace_id.to_string(),
    );

    // 8. execute physical plan
    let task = tokio::select! {
        ret = query_task.join() => {
            match ret {
                Ok(ret) => Ok(ret),
                Err(err) => {
                    log::error!("[trace_id {trace_id}] flight->search: datafusion execute error: {err}");
                    Err(Error::Message(err.to_string()))
                }
            }
        },
        _ = tokio::time::sleep(tokio::time::Duration::from_secs(timeout)) => {
            query_task.abort();
            log::error!("[trace_id {trace_id}] flight->search: search timeout");
            Err(Error::ErrorCode(ErrorCodes::SearchTimeout("flight->search: search timeout".to_string())))
        },
        _ = async {
            // fires on explicit cancel (query_manager API) or when the
            // client-disconnect stream guard cancels by trace_id; on OSS a
            // dropped registration resolves as Err, which must NOT cancel —
            // hold forever instead (the other arms decide then)
            match abort_receiver.await {
                Ok(_) => {}
                Err(_) => futures::future::pending::<()>().await,
            }
        } => {
            query_task.abort();
            log::info!("[trace_id {trace_id}] flight->search: search canceled");
            Err(Error::ErrorCode(ErrorCodes::SearchCancelQuery("flight->search: search canceled".to_string())))
        }
    };

    // release lock
    drop(_lock);

    // 9. get data from datafusion
    let (data, mut scan_stats, mut partial_err): (Vec<RecordBatch>, ScanStats, String) = match task
    {
        Ok(Ok(data)) => Ok(data),
        Ok(Err(err)) => Err(err),
        Err(err) => Err(err),
    }?;
    // a skipped-segment shortfall makes the response partial: the user is
    // TOLD the oldest unbuilt data is missing rather than seeing a failed
    // query (backlog outage, 2026-07-31) or a silently short count
    for msg in segment_shortfalls {
        if !partial_err.is_empty() {
            partial_err.push_str(" \n ");
        }
        partial_err.push_str(&msg);
    }

    log::info!(
        "[trace_id {trace_id}] flight->search: search finished, {}",
        took_watch.get_summary()
    );

    scan_stats.format_to_mb();
    scan_stats.file_list_took += file_id_list_took as i64;
    Ok((
        data,
        scan_stats,
        _took_wait,
        !partial_err.is_empty(),
        partial_err,
    ))
}

#[tracing::instrument(name = "service:search:cluster:flight:run_datafusion", skip_all)]
pub async fn run_datafusion(
    trace_id: String,
    req: Request,
    sql: Arc<Sql>,
    nodes: Vec<Node>,
    partitioned_file_lists: HashMap<TableReference, Vec<Vec<i64>>>,
    partitioned_bloom_vers: HashMap<TableReference, Vec<Vec<i64>>>,
) -> Result<(Vec<RecordBatch>, ScanStats, String)> {
    let cfg = get_config();
    let settings = TimeBoundSettings {
        enabled: cfg.limit.query_time_bound_enabled,
        min_limit: cfg.limit.query_time_bound_min_limit,
        probe_timeout: std::time::Duration::from_millis(
            cfg.limit.query_time_bound_probe_timeout_ms,
        ),
    };
    run_datafusion_with(
        trace_id,
        req,
        sql,
        nodes,
        partitioned_file_lists,
        partitioned_bloom_vers,
        settings,
    )
    .await
}

/// The `ZO_QUERY_TIME_BOUND_*` settings of one search.
#[derive(Debug, Clone, Copy)]
struct TimeBoundSettings {
    enabled: bool,
    min_limit: usize,
    probe_timeout: std::time::Duration,
}

async fn run_datafusion_with(
    trace_id: String,
    req: Request,
    sql: Arc<Sql>,
    nodes: Vec<Node>,
    partitioned_file_lists: HashMap<TableReference, Vec<Vec<i64>>>,
    partitioned_bloom_vers: HashMap<TableReference, Vec<Vec<i64>>>,
    settings: TimeBoundSettings,
) -> Result<(Vec<RecordBatch>, ScanStats, String)> {
    // the queriers a time bound could spare rows on, if the search may take one
    let stream = if settings.enabled {
        time_bound_stream(&req, &sql)
    } else {
        None
    };
    let probe_partitions = stream.and_then(|stream| {
        let querier_only = nodes
            .iter()
            .map(|node| node.is_querier() && !node.is_ingester())
            .collect_vec();
        let probed = time_bound::probe_partitions(
            &querier_only,
            partitioned_file_lists.get(stream)?,
            partitioned_bloom_vers.get(stream).map(Vec::as_slice),
        )?;
        Some((stream.clone(), probed))
    });
    let Some((stream, probed)) = probe_partitions else {
        let planned = plan_datafusion(
            &trace_id,
            &req,
            &sql,
            nodes,
            partitioned_file_lists,
            partitioned_bloom_vers,
        )
        .await?;
        return collect_datafusion(&trace_id, planned, &sql).await;
    };

    // the search as it runs without a time bound; its plan tells whether it
    // is a top-N by _timestamp that the index answers
    let whole = plan_datafusion(
        &trace_id,
        &req,
        &sql,
        nodes.clone(),
        partitioned_file_lists.clone(),
        partitioned_bloom_vers.clone(),
    )
    .await?;
    let bound_plan = match time_bound::analyze(&whole.plan) {
        Ok(bound_plan) if bound_plan.limit >= settings.min_limit => bound_plan,
        Ok(_) => return collect_datafusion(&trace_id, whole, &sql).await,
        Err(reason) => {
            log::debug!("[trace_id {trace_id}] flight->search: no time bound: {reason}");
            return collect_datafusion(&trace_id, whole, &sql).await;
        }
    };

    // the probe: the same search for _timestamp only, on those queriers
    let probe_sql = match time_bound::probe_sql(&sql, bound_plan.limit, bound_plan.ascend) {
        Ok(probe_sql) => Arc::new(probe_sql),
        Err(reason) => {
            log::debug!("[trace_id {trace_id}] flight->search: no time bound: {reason}");
            return collect_datafusion(&trace_id, whole, &sql).await;
        }
    };
    let probe_trace_id = format!("{trace_id}-tb");
    let probe_queriers = probed.nodes.len();
    let probe = plan_time_bound_probe(
        &probe_trace_id,
        &req,
        &probe_sql,
        &bound_plan,
        probed.nodes.iter().map(|i| nodes[*i].clone()).collect(),
        HashMap::from([(stream.clone(), probed.file_ids)]),
        if partitioned_bloom_vers.contains_key(&stream) {
            HashMap::from([(stream, probed.bloom_vers)])
        } else {
            HashMap::new()
        },
    )
    .await;
    let probe = match probe {
        Ok(probe) => probe,
        Err(reason) => {
            // the search is not harmed, but a search that passed the analysis
            // is expected to have a probe: say so
            log::warn!(
                "[trace_id {trace_id}] flight->search: time bound probe not planned: {reason}"
            );
            metrics::QUERY_TIME_BOUND_TOTAL
                .with_label_values(&["probe_not_planned"])
                .inc();
            return collect_datafusion(&trace_id, whole, &sql).await;
        }
    };

    let Some(range) = req.time_range else {
        // time_bound_stream admits searches with a time range only
        return collect_datafusion(&trace_id, whole, &sql).await;
    };
    let mut passes = LeaderPasses {
        trace_id: trace_id.clone(),
        req,
        sql,
        nodes,
        partitioned_file_lists,
        partitioned_bloom_vers,
        whole: Some(whole),
        probe: Some((probe_trace_id, probe_sql, probe)),
        probe_stats: ScanStats::default(),
    };
    let (output, report) =
        time_bound::run(&mut passes, &bound_plan, range, settings.probe_timeout).await?;
    metrics::QUERY_TIME_BOUND_TOTAL
        .with_label_values(&[report.outcome.as_str()])
        .inc();
    let line = format!(
        "[trace_id {trace_id}] flight->search: time bound {}: limit {} {}, probe: {} rows in {} ms \
         from {} files on {probe_queriers} queriers, bound: {:?}, range: {range:?} -> {:?}, \
         search: {} rows from {} files",
        report.outcome.as_str(),
        bound_plan.limit,
        if bound_plan.ascend { "asc" } else { "desc" },
        report.probe_rows,
        report.probe_took_ms,
        passes.probe_stats.files,
        report.bound,
        report.range,
        LeaderPasses::rows(&output),
        output.1.files,
    );
    match &report.reason {
        // the probe failed or answered something else than it was asked
        Some(reason) => log::warn!("{line}, reason: {reason}"),
        None => log::info!("{line}"),
    }
    Ok(output)
}

/// The stream of a search that may take a time bound, as far as the request
/// tells without a plan: the search reads one stream whose files carry the
/// index, it has a time range, and it is not sampled.
fn time_bound_stream<'a>(req: &Request, sql: &'a Sql) -> Option<&'a TableReference> {
    let cfg = get_config();
    let [stream] = sql.stream_names.as_slice() else {
        return None;
    };
    let has_range = req.time_range == Some(sql.time_range)
        && sql.time_range.0 > 0
        && sql.time_range.0 < sql.time_range.1;
    let is_enrichment = stream
        .schema()
        .is_some_and(|schema| schema == "enrich" || schema == "enrichment_tables");
    (cfg.common.inverted_index_enabled
        && !config::is_vix_index_disabled(stream.get_stream_type(sql.stream_type))
        && has_range
        && !is_enrichment
        && sql.sampling_config.is_none())
    .then_some(stream)
}

/// Plans the probe of `bound_plan` for the given queriers and verifies on the
/// plan that it is the search it stands for: the same limit and order, the
/// same condition for the index, no offset, and a scan of `_timestamp` alone.
async fn plan_time_bound_probe(
    probe_trace_id: &str,
    req: &Request,
    probe_sql: &Arc<Sql>,
    bound_plan: &time_bound::TimeBoundPlan,
    nodes: Vec<Node>,
    file_lists: HashMap<TableReference, Vec<Vec<i64>>>,
    bloom_vers: HashMap<TableReference, Vec<Vec<i64>>>,
) -> std::result::Result<PlannedSearch, String> {
    let mut probe_req = req.clone();
    probe_req.trace_id = probe_trace_id.to_string();
    let planned = plan_datafusion(
        probe_trace_id,
        &probe_req,
        probe_sql,
        nodes,
        file_lists,
        bloom_vers,
    )
    .await
    .map_err(|e| e.to_string())?;
    if !time_bound::analyze(&planned.plan)?.is_probe_of(bound_plan) {
        return Err(format!(
            "the probe is not the search for _timestamp only: {}",
            probe_sql.sql
        ));
    }
    Ok(planned)
}

/// A search planned on the leader, ready to run.
struct PlannedSearch {
    ctx: SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    is_complete_cache_hit: Arc<Mutex<bool>>,
}

/// The searches of one query that takes a time bound.
struct LeaderPasses {
    trace_id: String,
    req: Request,
    sql: Arc<Sql>,
    nodes: Vec<Node>,
    partitioned_file_lists: HashMap<TableReference, Vec<Vec<i64>>>,
    partitioned_bloom_vers: HashMap<TableReference, Vec<Vec<i64>>>,
    /// The search over the whole range, already planned.
    whole: Option<PlannedSearch>,
    /// The probe with its trace id and statement, already planned.
    probe: Option<(String, Arc<Sql>, PlannedSearch)>,
    probe_stats: ScanStats,
}

impl LeaderPasses {
    /// Plans and runs the search with `req`: the same statement, nodes and
    /// files as the search over the whole range.
    async fn search_with(&self, req: &Request) -> Result<(Vec<RecordBatch>, ScanStats, String)> {
        let planned = plan_datafusion(
            &req.trace_id,
            req,
            &self.sql,
            self.nodes.clone(),
            self.partitioned_file_lists.clone(),
            self.partitioned_bloom_vers.clone(),
        )
        .await?;
        collect_datafusion(&req.trace_id, planned, &self.sql).await
    }
}

impl TimeBoundPasses for LeaderPasses {
    type Output = (Vec<RecordBatch>, ScanStats, String);
    type Error = Error;

    async fn probe(&mut self) -> Result<ProbeAnswer> {
        let Some((trace_id, sql, planned)) = self.probe.take() else {
            return Err(Error::Message("time bound probe ran twice".to_string()));
        };
        let (batches, scan_stats, partial_err) =
            collect_datafusion(&trace_id, planned, &sql).await?;
        self.probe_stats = scan_stats;
        Ok(ProbeAnswer {
            batches,
            partial: !partial_err.is_empty(),
        })
    }

    async fn search(&mut self, pass: SearchPass) -> Result<Self::Output> {
        // the plan made for the decision serves the whole range only; any
        // other pass releases it and its context before it runs
        let whole = self.whole.take();
        match pass {
            SearchPass::Whole => match whole {
                Some(planned) => collect_datafusion(&self.trace_id, planned, &self.sql).await,
                None => self.search_with(&self.req).await,
            },
            SearchPass::Narrowed(range) => {
                drop(whole);
                // the followers take their time range from the request; the
                // statement, the nodes and the file lists stay as they are. A
                // file that lies beyond the bound gives a follower no
                // candidate, so no row of it is fetched: a follower of this
                // build answers it from the file list metadata, one of the
                // previous build looks it up in the index again
                let mut req = self.req.clone();
                req.time_range = Some(range);
                self.search_with(&req).await
            }
            SearchPass::WholeAfterShortPage => {
                drop(whole);
                let mut req = self.req.clone();
                req.trace_id = format!("{}-tbf", self.trace_id);
                self.search_with(&req).await
            }
        }
    }

    fn rows(output: &Self::Output) -> usize {
        output.0.iter().map(RecordBatch::num_rows).sum()
    }
}

async fn plan_datafusion(
    trace_id: &str,
    req: &Request,
    sql: &Arc<Sql>,
    nodes: Vec<Node>,
    partitioned_file_lists: HashMap<TableReference, Vec<Vec<i64>>>,
    partitioned_bloom_vers: HashMap<TableReference, Vec<Vec<i64>>>,
) -> Result<PlannedSearch> {
    let cfg = get_config();

    let is_complete_cache_hit = Arc::new(Mutex::new(false));
    let ctx = SearchContextBuilder::new()
        .target_partitions(cfg.limit.cpu_num)
        .add_context(PhysicalOptimizerContext::RemoteScan(RemoteScanContext {
            nodes: nodes.into_arc_vec(),
            partitioned_file_lists,
            partitioned_bloom_vers,
            context: tracing::Span::current().context(),
            is_leader: false,
        }))
        .add_context(PhysicalOptimizerContext::StreamingAggregation(
            StreamingAggregationContext::new(req, is_complete_cache_hit.clone()).await?,
        ))
        .add_context(PhysicalOptimizerContext::AggregateTopk)
        .build(req, sql)
        .await?;

    log::info!(
        "[trace_id {trace_id}] flight->search: datafusion context created with target_partitions: {}",
        ctx.state().config().target_partitions(),
    );

    // register table
    register_table(&ctx, sql).await?;

    // create physical plan
    let plan = create_physical_plan(&ctx, &sql.sql).await.map_err(|e| {
        log::error!("[trace_id {trace_id}] flight->search: create physical plan error: {e}");
        e
    })?;

    if cfg.common.print_key_sql {
        log::info!("[trace_id {trace_id}] leader physical plan");
        log::info!(
            "{}",
            config::meta::plan::generate_plan_string(trace_id, plan.as_ref())
        );
    }

    Ok(PlannedSearch {
        ctx,
        plan,
        is_complete_cache_hit,
    })
}

async fn collect_datafusion(
    trace_id: &str,
    planned: PlannedSearch,
    sql: &Sql,
) -> Result<(Vec<RecordBatch>, ScanStats, String)> {
    let PlannedSearch {
        ctx,
        plan: physical_plan,
        is_complete_cache_hit,
    } = planned;
    let mut aggs_cache_ratio = 0;
    if *is_complete_cache_hit.lock() {
        aggs_cache_ratio = 100;
    }
    // run datafusion
    let datafusion_start = std::time::Instant::now();
    let ret = datafusion::physical_plan::collect(physical_plan.clone(), ctx.task_ctx()).await;
    let peak_memory = get_peak_memory_from_ctx(&ctx).load(Ordering::Relaxed);
    let mut visit = ScanStatsVisitor::new();
    let _ = visit_execution_plan(physical_plan.as_ref(), &mut visit);
    if let Err(e) = ret {
        log::error!("[trace_id {trace_id}] flight->search: datafusion collect error: {e}");
        Err(e.into())
    } else {
        log::info!(
            "{}",
            search_inspector_fields(
                format!("[trace_id {trace_id}] flight->search: datafusion collect done"),
                SearchInspectorFieldsBuilder::new()
                    .trace_id(trace_id.to_string())
                    .node_name(LOCAL_NODE.name.clone())
                    .component("flight:run_datafusion collect done".to_string())
                    .search_role("follower".to_string())
                    .duration(datafusion_start.elapsed().as_millis() as usize)
                    .build()
            )
        );
        visit.scan_stats.aggs_cache_ratio = aggs_cache_ratio;
        visit.scan_stats.peak_memory_usage = peak_memory.max(visit.peak_memory) as i64;
        ret.map(|data| {
            check_query_default_limit_exceeded(
                data.iter().fold(0, |acc, batch| acc + batch.num_rows()),
                &mut visit.partial_err,
                sql,
            );
            (data, visit.scan_stats, visit.partial_err)
        })
        .map_err(|e| e.into())
    }
}

pub async fn get_online_querier_nodes(
    trace_id: &str,
    _org_id: &str,
    _stream_key: &str,
    role_group: Option<RoleGroup>,
) -> Result<Vec<Node>> {
    // get nodes from cluster
    let cfg = get_config();
    let nodes = if cfg.common.feature_query_skip_wal {
        cluster::get_cached_online_querier_nodes(role_group).await
    } else {
        cluster::get_cached_online_query_nodes(role_group).await
    };
    let mut nodes = match nodes {
        Some(nodes) => nodes,
        None => {
            log::error!("[trace_id {trace_id}] flight->search: no querier node online");
            return Err(Error::Message("no querier node online".to_string()));
        }
    };
    nodes = config::meta::cluster::query_engine_nodes(nodes, trace_id).map_err(Error::Message)?;
    // sort nodes by node_id this will improve hit cache ratio
    nodes.sort_by(|a, b| a.grpc_addr.cmp(&b.grpc_addr));
    nodes.dedup_by(|a, b| a.grpc_addr == b.grpc_addr);
    nodes.sort_by_key(|x| x.id);

    let querier_num = nodes.iter().filter(|node| node.is_querier()).count();
    if querier_num == 0 {
        log::error!("[trace_id {trace_id}] flight->search: no querier node online");
        return Err(Error::Message("no querier node online".to_string()));
    }

    // use enterprise scheduler to filter nodes
    #[cfg(feature = "enterprise")]
    {
        // Failed WAL partitions must survive scheduling so the response remains partial.
        let unavailable_wal = nodes
            .iter()
            .filter(|n| n.is_ingester() && !n.has_compatible_query_engine())
            .cloned()
            .collect::<Vec<_>>();
        nodes.retain(|n| n.has_compatible_query_engine());
        // filter nodes by cpu
        nodes = o2_enterprise::enterprise::search::scheduler::filter_nodes_by_cpu(nodes);
        // filter nodes by slot admission
        nodes = o2_enterprise::enterprise::search::admission::node_selection::select_nodes(
            _org_id,
            _stream_key,
            nodes,
            role_group,
        )
        .await;
        nodes.extend(unavailable_wal);
        log::debug!(
            "[trace_id {trace_id}] flight->search: slot admission select_nodes for org: {_org_id}, nodes: {:?}",
            nodes.iter().map(|node| node.name.clone()).collect_vec()
        );
    }

    Ok(nodes)
}

#[tracing::instrument(name = "service:search:cluster:flight:partition_file_lists", skip_all)]
pub async fn partition_file_lists(
    file_id_lists: HashMap<TableReference, Vec<FileId>>,
    nodes: &[Node],
    group: Option<RoleGroup>,
) -> Result<HashMap<TableReference, Vec<Vec<i64>>>> {
    let mut file_partitions = HashMap::with_capacity(file_id_lists.len());
    for (stream_name, file_id_list) in file_id_lists {
        let partitions = partition_file_list(file_id_list, nodes, group).await?;
        file_partitions.insert(stream_name, partitions);
    }
    Ok(file_partitions)
}

pub async fn partition_file_list(
    file_id_list: Vec<FileId>,
    nodes: &[Node],
    group: Option<RoleGroup>,
) -> Result<Vec<Vec<i64>>> {
    let cfg = get_config();
    let querier_num = nodes.iter().filter(|node| node.is_querier()).count();
    let mut partition_strategy = cfg.common.feature_query_partition_strategy.clone();
    if cfg.cache_latest_files.enabled {
        partition_strategy = QueryPartitionStrategy::FileHash;
    }
    let partitions = match partition_strategy {
        QueryPartitionStrategy::FileNum => partition_file_by_nums(file_id_list, querier_num),
        QueryPartitionStrategy::FileSize => partition_file_by_bytes(file_id_list, querier_num),
        QueryPartitionStrategy::FileHash => {
            partition_file_by_hash(file_id_list, nodes, group).await
        }
    };
    let mut partition_file_list = Vec::with_capacity(nodes.len());
    let mut partitions = partitions.into_iter();
    // partition file list, push file list to querier node
    for node in nodes {
        if node.is_querier() {
            partition_file_list.push(partitions.next().unwrap());
        } else {
            partition_file_list.push(vec![]);
        }
    }
    Ok(partition_file_list)
}

/// The DB `bloom_ver` this query read for every listed id, per table.
/// Followers serve `FileKey`s from an id-keyed cache that never sees later
/// stamps or restamps, so the leader ships these alongside the ids. Tables in
/// which no row carries a version are omitted (nothing extra on the wire).
fn bloom_vers_by_table(
    file_id_lists: &HashMap<TableReference, Vec<FileId>>,
) -> HashMap<TableReference, HashMap<i64, i64>> {
    file_id_lists
        .iter()
        .filter_map(|(table, files)| {
            let vers: HashMap<i64, i64> = files
                .iter()
                .filter_map(|f| f.bloom_ver.map(|v| (f.id, v)))
                .collect();
            (!vers.is_empty()).then(|| (table.clone(), vers))
        })
        .collect()
}

/// Lay `bloom_vers` out exactly like `partitioned` (same tables, partitions
/// and id order) for `SearchInfo.file_bloom_ver_list`; ids without a known
/// version map to [`infra::file_list::BLOOM_VER_UNKNOWN`].
fn partition_bloom_vers(
    partitioned: &HashMap<TableReference, Vec<Vec<i64>>>,
    bloom_vers: &HashMap<TableReference, HashMap<i64, i64>>,
) -> HashMap<TableReference, Vec<Vec<i64>>> {
    partitioned
        .iter()
        .filter_map(|(table, partitions)| {
            let vers = bloom_vers.get(table)?;
            let lists = partitions
                .iter()
                .map(|ids| {
                    ids.iter()
                        .map(|id| {
                            vers.get(id)
                                .copied()
                                .unwrap_or(infra::file_list::BLOOM_VER_UNKNOWN)
                        })
                        .collect()
                })
                .collect();
            Some((table.clone(), lists))
        })
        .collect()
}

pub fn partition_file_by_nums(file_id_list: Vec<FileId>, querier_num: usize) -> Vec<Vec<i64>> {
    let file_distribute = distribute(file_id_list.len(), querier_num);

    let mut partitions = vec![Vec::new(); querier_num];

    for (i, num) in file_distribute.iter().enumerate() {
        if *num == 0 {
            break;
        }
        let start = file_distribute.iter().take(i).sum::<usize>();
        let end = start + num;
        partitions[i] = file_id_list[start..end].iter().map(|f| f.id).collect();
    }

    partitions
}

fn distribute(total: usize, n: usize) -> Vec<usize> {
    let base_value = total / n;
    let remainder = total % n;
    let mut buckets = vec![base_value; n];
    for item in buckets.iter_mut().take(remainder) {
        *item += 1;
    }
    buckets
}

pub fn partition_file_by_bytes(file_id_list: Vec<FileId>, querier_num: usize) -> Vec<Vec<i64>> {
    let mut partitions = vec![Vec::new(); querier_num];
    let sum_original_size = file_id_list.iter().map(|fk| fk.original_size).sum::<i64>();
    let avg_size = sum_original_size / querier_num as i64;
    let mut node_size = 0;
    let mut node_k = 0;
    for fk in file_id_list {
        node_size += fk.original_size;
        if node_size >= avg_size && node_k != querier_num - 1 && !partitions[node_k].is_empty() {
            node_size = fk.original_size;
            node_k += 1;
            partitions[node_k].push(fk.id);
            continue;
        }
        partitions[node_k].push(fk.id);
    }
    partitions
}

pub async fn partition_file_by_hash(
    file_id_list: Vec<FileId>,
    nodes: &[Node],
    group: Option<RoleGroup>,
) -> Vec<Vec<i64>> {
    let mut node_idx = HashMap::with_capacity(nodes.len());
    let mut idx = 0;
    for node in nodes {
        if !node.is_querier() {
            continue;
        }
        node_idx.insert(&node.name, idx);
        idx += 1;
    }
    let mut partitions = vec![Vec::new(); idx];
    if idx == 0 {
        return partitions;
    }

    // Build the allowed set from the selected querier nodes.  When all online
    // queriers are selected this degrades to the normal global-ring behaviour.
    // When only a subset is selected (e.g. max_nodes_per_query=3, strategy=org)
    // the ring walk skips nodes outside the subset, so every file maps to one
    // of the selected nodes without any fallback-to-0 imbalance.
    let allowed: HashSet<String> = node_idx.keys().map(|s| s.to_string()).collect();

    for fk in file_id_list {
        let node_name = cluster::get_node_from_consistent_hash_within(
            &fk.id.to_string(),
            &Role::Querier,
            group,
            &allowed,
        )
        .await;
        let idx = match node_name {
            Some(node_name) => match node_idx.get(&node_name) {
                Some(idx) => *idx,
                None => {
                    log::warn!("partition_file_by_hash: {node_name} not found in node_idx");
                    0
                }
            },
            None => {
                log::warn!(
                    "partition_file_by_hash: {} can't get a node from consistent hashing",
                    fk.id
                );
                0
            }
        };
        partitions[idx].push(fk.id);
    }
    partitions
}

/// One `(file_id, stripe_id)` slice assigned to a querier when a hot query touches
/// fewer files than `2 * queriers` (e.g. 2–8 compacted 4–8 GiB files across 20 queriers).
/// Consistent-hashing `"{file_id}:{stripe_id}"` spreads BOTH CPU and IO bandwidth
/// across all 20 queriers (20.5 GB/s EBS / 37.5 GB/s S3) while keeping 100% per-stripe
/// local 64 KiB Block Cache affinity!
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileStripePartition {
    pub file_id: i64,
    /// `None` means scan the entire file; `Some((stripe_idx, total_stripes))` scans one v4 stripe.
    pub stripe: Option<(u32, u32)>,
}

/// Distribute files across `nodes` using stripe-level consistent hashing when
/// `file_id_list.len() < 2 * queriers` and files expose multiple v4 stripes.
pub async fn partition_file_stripes_by_hash(
    file_id_list: &[FileId],
    stripe_counts: &HashMap<i64, u32>,
    nodes: &[Node],
    group: Option<RoleGroup>,
) -> Vec<Vec<FileStripePartition>> {
    let mut node_idx = HashMap::with_capacity(nodes.len());
    let mut idx = 0usize;
    for node in nodes {
        if !node.is_querier() {
            continue;
        }
        node_idx.insert(node.name.as_str(), idx);
        idx += 1;
    }
    let mut partitions = vec![Vec::new(); idx];
    if idx == 0 {
        return partitions;
    }
    let allowed: HashSet<String> = node_idx.keys().map(|s| s.to_string()).collect();
    let split_stripes = file_id_list.len() < idx.saturating_mul(2);

    for fk in file_id_list {
        let n_stripes = if split_stripes {
            stripe_counts.get(&fk.id).copied().unwrap_or(1).max(1)
        } else {
            1
        };
        if n_stripes <= 1 {
            let node_name = cluster::get_node_from_consistent_hash_within(
                &fk.id.to_string(),
                &Role::Querier,
                group,
                &allowed,
            )
            .await;
            let target = node_name
                .as_deref()
                .and_then(|n| node_idx.get(n).copied())
                .unwrap_or(0);
            partitions[target].push(FileStripePartition {
                file_id: fk.id,
                stripe: None,
            });
        } else {
            for s in 0..n_stripes {
                let hash_key = format!("{}:{s}", fk.id);
                let node_name = cluster::get_node_from_consistent_hash_within(
                    &hash_key,
                    &Role::Querier,
                    group,
                    &allowed,
                )
                .await;
                let target = node_name
                    .as_deref()
                    .and_then(|n| node_idx.get(n).copied())
                    .unwrap_or((s as usize) % idx);
                partitions[target].push(FileStripePartition {
                    file_id: fk.id,
                    stripe: Some((s, n_stripes)),
                });
            }
        }
    }
    partitions
}

type FileIdLists = (HashMap<TableReference, Vec<FileId>>, Vec<String>);

#[tracing::instrument(name = "service:search:cluster:flight:get_file_id_lists", skip_all)]
pub async fn get_file_id_lists(
    trace_id: &str,
    org_id: &str,
    stream_type: StreamType,
    stream_names: &[TableReference],
    time_range: (i64, i64),
) -> Result<FileIdLists> {
    config::metrics::file_list::observe(
        trace_id,
        get_file_id_lists_inner(trace_id, org_id, stream_type, stream_names, time_range),
    )
    .await
}

async fn get_file_id_lists_inner(
    trace_id: &str,
    org_id: &str,
    stream_type: StreamType,
    stream_names: &[TableReference],
    mut time_range: (i64, i64),
) -> Result<FileIdLists> {
    use config::metrics::file_list::Phase;

    let mut file_lists = HashMap::with_capacity(stream_names.len());
    // segment-WAL backlog shortfalls: reported through the standard partial
    // channel instead of failing the query (2026-07-31 outage)
    let mut shortfalls: Vec<String> = Vec::new();
    for stream in stream_names {
        let name = stream.stream_name();
        let stream_type = stream.get_stream_type(stream_type);
        // if stream is enrich, rewrite the time_range
        if let Some(schema) = stream.schema()
            && (schema == "enrich" || schema == "enrichment_tables")
        {
            let start = enrichment_table::get_start_time(org_id, &name).await;
            let end = now_micros();
            time_range = (start, end);
        }
        // segment-WAL mode: candidates MUST be read BEFORE the file_list
        // snapshot — a segment observed Built here has its L0 rows visible
        // to the snapshot below (segments_scan dup/gap ordering rules).
        let candidates_started = Instant::now();
        let candidates_timer = Phase::Candidates.start();
        let (seg_candidates, seg_shortfall) =
            crate::service::search::grpc::segments_scan::list_candidates(
                org_id,
                stream_type,
                &name,
                time_range,
            )
            .await?;
        let candidates_ms = candidates_started.elapsed().as_millis();
        drop(candidates_timer);
        if let Some(sf) = seg_shortfall {
            shortfalls.push(sf.message());
        }

        // Segment candidates need both ids and L0 provenance. Project both
        // from one causally consistent file-list snapshot instead of issuing
        // a second full file query after the id snapshot.
        let snapshot_started = Instant::now();
        let snapshot_timer = Phase::Snapshot.start();
        let (mut file_id_list, l0_coverage) = if seg_candidates.is_empty() {
            (
                crate::service::file_list::query_ids(
                    trace_id,
                    org_id,
                    stream_type,
                    &name,
                    time_range,
                )
                .await?,
                Default::default(),
            )
        } else {
            let snapshot = crate::service::file_list::query_ids_with_file(
                trace_id,
                org_id,
                stream_type,
                &name,
                time_range,
            )
            .await?;
            let _split_timer = Phase::SnapshotSplit.start();
            crate::service::search::grpc::segments_scan::split_snapshot_file_ids(
                snapshot,
                &seg_candidates,
            )
        };
        let snapshot_ms = snapshot_started.elapsed().as_millis();
        drop(snapshot_timer);
        let candidate_count = seg_candidates.len();
        let l0_range_count = l0_coverage.range_count();
        let l0_exact_id_count = l0_coverage.exact_id_count();

        let append_started = Instant::now();
        let append_timer = Phase::Append.start();
        crate::service::search::grpc::segments_scan::append_surviving(
            trace_id,
            org_id,
            stream_type,
            &name,
            seg_candidates,
            &l0_coverage,
            &mut file_id_list,
        )?;
        let append_ms = append_started.elapsed().as_millis();
        drop(append_timer);
        log::info!(
            "[trace_id {trace_id}] file id snapshot: {org_id}/{stream_type}/{name} candidates {}, files {}, L0 ranges {}, exact L0 ids {}, phase_ms candidates/snapshot/append {}/{}/{}",
            candidate_count,
            file_id_list.len(),
            l0_range_count,
            l0_exact_id_count,
            candidates_ms,
            snapshot_ms,
            append_ms,
        );
        file_lists.insert(stream.clone(), file_id_list);
    }
    Ok((file_lists, shortfalls))
}

#[cfg(test)]
mod tests {
    use infra::file_list::FileId;

    use super::*;

    /// A test process is a single all-roles node (`ZO_LOCAL_MODE`), which
    /// sends its whole plan to the queriers and merges nothing itself: there
    /// is no top-N of several followers to bound. With the setting on, the
    /// search of such a node runs as it does with the setting off and no probe
    /// is sent. The path with a probe needs a node that plans as a member of
    /// a cluster, which no test of this crate can be.
    #[tokio::test]
    async fn time_bound_setting_changes_nothing_on_a_single_node() {
        use arrow_schema::{DataType, Field, Schema};
        use config::meta::cluster::Role;

        infra::db_init().await.unwrap();
        let org = format!("time_bound_leader_{}", now_micros());
        let schema = Schema::new(vec![
            Field::new("_timestamp", DataType::Int64, false),
            Field::new("user_id", DataType::Utf8, true),
            Field::new("path", DataType::Utf8, true),
        ]);
        infra::schema::merge(&org, "access_logs", StreamType::Logs, &schema, Some(1))
            .await
            .unwrap();
        let end_time = now_micros();
        let query = proto::cluster_rpc::SearchQuery {
            sql: "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp ASC"
                .to_string(),
            from: 0,
            size: 500,
            start_time: end_time - 3_600_000_000,
            end_time,
            query_type: "UI".to_string(),
            ..Default::default()
        };
        let sql = Arc::new(
            Sql::new(&query, &org, StreamType::Logs, None)
                .await
                .unwrap(),
        );
        let stream = sql.stream_names[0].clone();
        // nothing listens on port 1
        let nodes = (0..3)
            .map(|i| Node {
                id: i,
                uuid: format!("q{i}"),
                name: format!("q{i}"),
                grpc_addr: "http://127.0.0.1:1".to_string(),
                role: vec![Role::Querier],
                ..Default::default()
            })
            .collect_vec();
        let file_lists = HashMap::from([(stream, vec![vec![1_i64], vec![2], vec![3]])]);
        // every outcome the leader counts, a probe that could not be planned
        // included
        let probes = || {
            [
                "applied",
                "few_candidates",
                "no_gain",
                "probe_partial",
                "probe_failed",
                "probe_timeout",
                "probe_invalid",
                "short_page",
                "probe_not_planned",
            ]
            .iter()
            .map(|outcome| {
                metrics::QUERY_TIME_BOUND_TOTAL
                    .with_label_values(&[outcome])
                    .get()
            })
            .sum::<u64>()
        };

        let mut answers = Vec::new();
        for enabled in [false, true] {
            let trace_id = format!("{org}-{enabled}");
            let req = Request {
                trace_id: trace_id.clone(),
                org_id: org.clone(),
                stream_type: StreamType::Logs,
                timeout: 10,
                time_range: Some(sql.time_range),
                ..Default::default()
            };
            let probes_before = probes();
            let (batches, _, partial_err) = run_datafusion_with(
                trace_id,
                req,
                sql.clone(),
                nodes.clone(),
                file_lists.clone(),
                HashMap::new(),
                TimeBoundSettings {
                    enabled,
                    min_limit: 100,
                    probe_timeout: std::time::Duration::from_secs(10),
                },
            )
            .await
            .unwrap();
            assert_eq!(probes(), probes_before, "enabled={enabled}");
            let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
            answers.push((rows, partial_err.is_empty()));
        }
        // no follower answered: no row, and the answer says it is partial
        assert_eq!(answers, vec![(0, false), (0, false)]);
    }

    #[tokio::test]
    async fn metatime_leader_sqlite_phases_preserve_file_ids() {
        use std::time::Duration;

        use config::{meta::stream::FileMeta, metrics::file_list::Phase};
        use infra::wal_segments::{SegmentMeta, SegmentStatus};

        std::fs::create_dir_all(&get_config().common.data_db_dir).unwrap();
        infra::file_list::create_table().await.unwrap();
        infra::wal_segments::create_table().await.unwrap();
        let org = format!("metatime_leader_{}", now_micros());
        let streams = [
            TableReference::from("with_segment"),
            TableReference::from("files_only"),
        ];
        let min_ts = 1_609_459_200_000_000;
        let max_ts = min_ts + 1000;
        let meta = FileMeta {
            min_ts,
            max_ts,
            records: 7,
            original_size: 100,
            ..Default::default()
        };
        let mut expected = Vec::new();
        for stream in &streams {
            expected.push(
                infra::file_list::add(
                    "",
                    &format!(
                        "files/{org}/logs/{}/2021/01/01/00/one.parquet",
                        stream.stream_name()
                    ),
                    &meta,
                )
                .await
                .unwrap(),
            );
        }
        let segment_id = infra::wal_segments::add(&SegmentMeta {
            id: 0,
            node_uuid: org.clone(),
            seq: 1,
            object_key: format!("wal_segments/{org}/00000000000000000001"),
            min_ts,
            max_ts,
            size: 200,
            streams: vec![format!("{org}/logs/with_segment")],
            stream_ranges: Vec::new(),
            status: SegmentStatus::Pending,
            builder_node: String::new(),
            created_at: 0,
            updated_at: 0,
        })
        .await
        .unwrap();
        let (result, timings) = config::metrics::file_list::capture(get_file_id_lists_inner(
            "metatime-trace",
            &org,
            StreamType::Logs,
            &streams,
            (min_ts, max_ts),
        ))
        .await;
        let (files, shortfalls) = result.unwrap();
        assert!(shortfalls.is_empty());
        for (index, stream) in streams.iter().enumerate() {
            let mut expected_ids = vec![expected[index]];
            if index == 0 && get_config().common.ingest_segment_mode {
                expected_ids.push(-segment_id);
            }
            assert_eq!(
                files[stream].iter().map(|f| f.id).collect::<Vec<_>>(),
                expected_ids
            );
            assert_eq!(files[stream][0].records, 7);
            assert_eq!(files[stream][0].original_size, 100);
        }
        for phase in [
            Phase::Candidates,
            Phase::Snapshot,
            Phase::SnapshotDb,
            Phase::SnapshotSchedule,
            Phase::SnapshotAcquire,
            Phase::SnapshotSql,
            Phase::SnapshotCollect,
            Phase::SnapshotDump,
            Phase::SnapshotMerge,
            Phase::Append,
        ] {
            assert!(timings.duration(phase) > Duration::ZERO, "{phase:?}");
        }
        if get_config().common.ingest_segment_mode {
            for phase in [
                Phase::CandidateAcquire,
                Phase::CandidateSql,
                Phase::CandidateConvert,
                Phase::CandidatePrune,
                Phase::SnapshotSplit,
            ] {
                assert!(timings.duration(phase) > Duration::ZERO, "{phase:?}");
            }
        }
        assert_eq!(
            timings.duration(Phase::Total),
            timings.duration(Phase::Candidates)
                + timings.duration(Phase::Snapshot)
                + timings.duration(Phase::Append)
                + timings.duration(Phase::Other)
        );
    }

    fn make_file_id(id: i64, size: i64) -> FileId {
        FileId {
            id,
            records: 10,
            original_size: size,
            deleted: false,
            bloom_ver: None,
        }
    }

    #[test]
    fn test_distribute_even() {
        let buckets = distribute(10, 5);
        assert_eq!(buckets, vec![2, 2, 2, 2, 2]);
    }

    #[test]
    fn test_distribute_with_remainder() {
        let buckets = distribute(10, 3);
        assert_eq!(buckets, vec![4, 3, 3]);
    }

    #[test]
    fn test_distribute_fewer_than_nodes() {
        let buckets = distribute(2, 5);
        assert_eq!(buckets, vec![1, 1, 0, 0, 0]);
    }

    #[test]
    fn test_distribute_single_node() {
        let buckets = distribute(7, 1);
        assert_eq!(buckets, vec![7]);
    }

    #[test]
    fn test_partition_file_by_nums_even() {
        let files: Vec<FileId> = (1..=6).map(|i| make_file_id(i, 100)).collect();
        let parts = partition_file_by_nums(files, 3);
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0], vec![1, 2]);
        assert_eq!(parts[1], vec![3, 4]);
        assert_eq!(parts[2], vec![5, 6]);
    }

    #[test]
    fn test_partition_file_by_nums_more_nodes_than_files() {
        let files: Vec<FileId> = (1..=2).map(|i| make_file_id(i, 100)).collect();
        let parts = partition_file_by_nums(files, 5);
        assert_eq!(parts.len(), 5);
        assert_eq!(parts[0], vec![1]);
        assert_eq!(parts[1], vec![2]);
        // remaining partitions empty
        assert!(parts[2].is_empty());
        assert!(parts[3].is_empty());
        assert!(parts[4].is_empty());
    }

    #[test]
    fn test_partition_file_by_bytes_basic() {
        let files: Vec<FileId> = vec![
            make_file_id(1, 100),
            make_file_id(2, 100),
            make_file_id(3, 100),
            make_file_id(4, 100),
        ];
        let parts = partition_file_by_bytes(files, 2);
        assert_eq!(parts.len(), 2);
        // total = 400, avg = 200, so 2 files per partition
        let total_ids: Vec<i64> = parts.iter().flatten().cloned().collect();
        assert_eq!(total_ids.len(), 4);
    }

    #[test]
    fn bloom_ver_lists_follow_the_file_partitioning() {
        let logs = TableReference::from("logs");
        let traces = TableReference::from("traces");
        let mut file_id_lists = HashMap::new();
        file_id_lists.insert(
            logs.clone(),
            (1..=5)
                .map(|i| FileId {
                    // id 4 comes from file_list_dump: version unknown
                    bloom_ver: (i != 4).then_some(i * 100),
                    ..make_file_id(i, 100)
                })
                .collect::<Vec<_>>(),
        );
        // no row carries a version: the table is omitted entirely
        file_id_lists.insert(traces.clone(), vec![make_file_id(9, 100)]);
        let by_table = bloom_vers_by_table(&file_id_lists);
        assert!(!by_table.contains_key(&traces));

        let mut partitioned = HashMap::new();
        for (table, files) in file_id_lists {
            partitioned.insert(table, partition_file_by_nums(files, 2));
        }
        let vers = partition_bloom_vers(&partitioned, &by_table);
        assert!(!vers.contains_key(&traces));
        let ids = &partitioned[&logs];
        let logs_vers = &vers[&logs];
        assert_eq!(logs_vers.len(), ids.len());
        for (ids, vers) in ids.iter().zip(logs_vers) {
            assert_eq!(ids.len(), vers.len());
            for (id, ver) in ids.iter().zip(vers) {
                let want = if *id == 4 {
                    infra::file_list::BLOOM_VER_UNKNOWN
                } else {
                    id * 100
                };
                assert_eq!(*ver, want, "id {id}");
            }
        }
    }
}
