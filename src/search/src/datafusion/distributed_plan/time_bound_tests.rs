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

//! Tests of the time bound.
//!
//! Three levels: the pure parts (bound, narrowing, probe partitions, probe
//! statement), the driver against a model of today's engine with several
//! followers, and the planning decision on leader plans built exactly like
//! `run_datafusion` (`core::search::cluster::flight`) builds them. The gRPC
//! exchange between a leader and real followers is not reachable in-process.

use std::{sync::Arc, time::Duration};

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use config::{
    datafusion::request::Request,
    meta::{cluster::NodeInfo, stream::StreamType},
};
use datafusion::physical_plan::{ExecutionPlan, displayable};
use hashbrown::HashMap;
use proto::cluster_rpc::SearchQuery;

use super::*;
use crate::datafusion::{
    context::{SearchContextBuilder, register_table},
    optimizer::{
        context::{PhysicalOptimizerContext, RemoteScanContext},
        create_physical_plan,
        physical_optimizer::remote_scan::test_cluster_role,
    },
};

fn timestamps(values: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "_timestamp",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(values.to_vec()))],
    )
    .unwrap()
}

// ---- the bound ----

#[test]
fn bound_is_the_last_timestamp_in_search_order() {
    // ascending: the largest of the N; the batches may arrive in any order
    let batches = [timestamps(&[10, 20]), timestamps(&[30, 40, 50])];
    assert_eq!(bound_of(&batches, 5, true), Ok(Some(50)));
    let batches = [timestamps(&[30, 40, 50]), timestamps(&[10, 20])];
    assert_eq!(bound_of(&batches, 5, true), Ok(Some(50)));
    // descending: the smallest of the N
    let batches = [timestamps(&[50, 40]), timestamps(&[30, 20, 10])];
    assert_eq!(bound_of(&batches, 5, false), Ok(Some(10)));
}

#[test]
fn bound_with_ties_at_the_cut_is_the_tied_timestamp() {
    // five rows asked for, three rows share the timestamp of the fifth
    assert_eq!(
        bound_of(&[timestamps(&[1, 2, 7, 7, 7])], 5, true),
        Ok(Some(7))
    );
    assert_eq!(
        bound_of(&[timestamps(&[9, 8, 3, 3, 3])], 5, false),
        Ok(Some(3))
    );
    // every row at one timestamp
    assert_eq!(bound_of(&[timestamps(&[4, 4, 4])], 3, true), Ok(Some(4)));
}

#[test]
fn fewer_rows_than_the_limit_give_no_bound() {
    assert_eq!(bound_of(&[timestamps(&[1, 2, 3])], 4, true), Ok(None));
    assert_eq!(bound_of(&[], 4, true), Ok(None));
    assert_eq!(bound_of(&[timestamps(&[])], 1, false), Ok(None));
}

#[test]
fn an_answer_that_is_not_the_probe_asked_for_is_rejected() {
    // more rows than the limit
    assert!(bound_of(&[timestamps(&[1, 2, 3])], 2, true).is_err());
    // a null timestamp
    let nullable = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "_timestamp",
            DataType::Int64,
            true,
        )])),
        vec![Arc::new(Int64Array::from(vec![Some(1), None]))],
    )
    .unwrap();
    assert!(bound_of(&[nullable], 2, true).is_err());
    // no _timestamp column, or one of another type
    let other = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )
    .unwrap();
    assert!(bound_of(&[other], 2, true).is_err());
    let text = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "_timestamp",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from(vec!["1", "2"]))],
    )
    .unwrap();
    assert!(bound_of(&[text], 2, true).is_err());
}

// ---- the narrowing ----

#[test]
fn narrowing_keeps_the_rows_at_the_bound() {
    // ascending: [start, bound + 1), so `_timestamp < end` still admits bound
    assert_eq!(narrow((100, 200), 150, true), Ok(Some((100, 151))));
    // descending: [bound, end), so `_timestamp >= start` still admits bound
    assert_eq!(narrow((100, 200), 150, false), Ok(Some((150, 200))));
    // the bound at the near edge leaves one timestamp
    assert_eq!(narrow((100, 200), 100, true), Ok(Some((100, 101))));
    assert_eq!(narrow((100, 200), 199, false), Ok(Some((199, 200))));
}

#[test]
fn a_bound_at_the_far_edge_cuts_nothing() {
    assert_eq!(narrow((100, 200), 199, true), Ok(None));
    assert_eq!(narrow((100, 200), 100, false), Ok(None));
}

#[test]
fn a_bound_outside_the_range_is_rejected() {
    for ascend in [true, false] {
        assert!(narrow((100, 200), 99, ascend).is_err());
        assert!(narrow((100, 200), 200, ascend).is_err());
        assert!(narrow((100, i64::MAX), i64::MAX, ascend).is_err());
    }
    // the last admissible timestamp does not overflow
    assert_eq!(narrow((100, i64::MAX), i64::MAX - 1, true), Ok(None));
}

// ---- the probe partitions ----

#[test]
fn the_probe_goes_to_queriers_with_stored_files_only() {
    // nodes: querier, querier without files, ingester, querier, querier
    // holding write-ahead segments (negative ids) next to one stored file
    let querier_only = [true, true, false, true, true];
    let file_ids = vec![vec![11, 12], vec![], vec![], vec![31], vec![-5, 41, -6]];
    let bloom_vers = vec![vec![1, 2], vec![], vec![], vec![3], vec![7, 4, 8]];
    let probed = probe_partitions(&querier_only, &file_ids, Some(&bloom_vers)).unwrap();
    assert_eq!(probed.nodes, vec![0, 3, 4]);
    assert_eq!(probed.file_ids, vec![vec![11, 12], vec![31], vec![41]]);
    // the bloom versions stay next to their ids
    assert_eq!(probed.bloom_vers, vec![vec![1, 2], vec![3], vec![4]]);
    // without bloom versions none are made up
    let probed = probe_partitions(&querier_only, &file_ids, None).unwrap();
    assert_eq!(probed.file_ids, vec![vec![11, 12], vec![31], vec![41]]);
    assert!(probed.bloom_vers.is_empty());
}

#[test]
fn one_follower_with_files_needs_no_probe() {
    // one querier holds everything
    assert!(probe_partitions(&[true, true], &[vec![1, 2, 3], vec![]], None).is_none());
    // the second holder is an ingester (also a querier or not): not probed
    assert!(probe_partitions(&[true, false], &[vec![1], vec![2]], None).is_none());
    // the second querier holds write-ahead segments only
    assert!(probe_partitions(&[true, true], &[vec![1], vec![-2]], None).is_none());
    // lists that do not line up with the nodes or with each other
    assert!(probe_partitions(&[true], &[vec![1], vec![2]], None).is_none());
    assert!(
        probe_partitions(&[true, true], &[vec![1], vec![2]], Some(&[vec![1], vec![]])).is_none()
    );
}

// ---- the driver, against a model of today's engine ----

/// A stored or write-ahead row: its timestamp and an identity standing for
/// everything else the search returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Row {
    ts: i64,
    id: u32,
}

#[derive(Debug, Clone, Default)]
struct Follower {
    rows: Vec<Row>,
    /// An ingester: its rows are in the write-ahead log, the probe skips it.
    ingester: bool,
}

/// How the model cuts rows of equal timestamp, standing for the cuts today's
/// engine leaves open (`select_nth_unstable` in the follower, arrival order
/// in the leader's merge).
#[derive(Debug, Clone, Copy)]
enum Ties {
    LowIdFirst,
    HighIdFirst,
}

/// Today's engine: every follower returns its best N rows of the range, the
/// leader merges them, keeps N and skips the offset.
#[derive(Debug, Clone)]
struct Engine {
    followers: Vec<Follower>,
    limit: usize,
    skip: usize,
    ascend: bool,
    ties: Ties,
}

impl Engine {
    fn order(&self, rows: &mut [Row]) {
        rows.sort_by(|a, b| {
            let by_time = if self.ascend {
                a.ts.cmp(&b.ts)
            } else {
                b.ts.cmp(&a.ts)
            };
            by_time.then_with(|| match self.ties {
                Ties::LowIdFirst => a.id.cmp(&b.id),
                Ties::HighIdFirst => b.id.cmp(&a.id),
            })
        });
    }

    /// The best N rows of one follower in `range`: the rows it fetches.
    fn follower_rows(&self, follower: &Follower, range: (i64, i64)) -> Vec<Row> {
        let mut rows = follower
            .rows
            .iter()
            .copied()
            .filter(|row| row.ts >= range.0 && row.ts < range.1)
            .collect::<Vec<_>>();
        self.order(&mut rows);
        rows.truncate(self.limit);
        rows
    }

    /// The page of the search over `range` and the rows the followers fetched.
    fn search(&self, range: (i64, i64)) -> (Vec<Row>, usize) {
        let mut merged = Vec::new();
        let mut fetched = 0;
        for follower in &self.followers {
            let rows = self.follower_rows(follower, range);
            fetched += rows.len();
            merged.extend(rows);
        }
        self.order(&mut merged);
        merged.truncate(self.limit);
        (merged.into_iter().skip(self.skip).collect(), fetched)
    }

    /// All matching rows of `range`.
    fn matches(&self, range: (i64, i64)) -> Vec<Row> {
        self.followers
            .iter()
            .flat_map(|follower| follower.rows.iter().copied())
            .filter(|row| row.ts >= range.0 && row.ts < range.1)
            .collect()
    }

    fn plan(&self) -> TimeBoundPlan {
        TimeBoundPlan {
            limit: self.limit,
            ascend: self.ascend,
            full_page: self.limit - self.skip,
            condition: IndexCondition::default(),
            scan_columns: vec![],
        }
    }
}

/// Whether `page` is a page today's engine may return for `range`: its
/// timestamps are the ones at ranks `skip..limit` of all matching rows (those
/// are fixed, ties or not) and its rows are distinct matching rows.
fn is_a_page_of_todays_engine(engine: &Engine, range: (i64, i64), page: &[Row]) -> bool {
    let matches = engine.matches(range);
    let mut expected = matches.iter().map(|row| row.ts).collect::<Vec<_>>();
    expected.sort_unstable();
    if !engine.ascend {
        expected.reverse();
    }
    expected.truncate(engine.limit);
    let expected = expected.into_iter().skip(engine.skip).collect::<Vec<_>>();
    let distinct = page.iter().collect::<hashbrown::HashSet<_>>();
    page.iter().map(|row| row.ts).collect::<Vec<_>>() == expected
        && distinct.len() == page.len()
        && page.iter().all(|row| matches.contains(row))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeFault {
    None,
    Error,
    Partial,
    Slow,
    /// Answers with one row more than asked for.
    TooManyRows,
}

/// A change of the data between the probe and the first search.
type Change = Box<dyn FnOnce(&mut Engine) + Send>;

/// The leader's passes over the model. `before_search` changes the data
/// between the probe and the first search, like time does.
struct ModelPasses {
    engine: Engine,
    range: (i64, i64),
    probe_fault: ProbeFault,
    before_search: Option<Change>,
    fail_narrowed: bool,
    passes: Vec<SearchPass>,
    fetched: Vec<usize>,
}

impl ModelPasses {
    fn new(engine: Engine, range: (i64, i64)) -> Self {
        Self {
            engine,
            range,
            probe_fault: ProbeFault::None,
            before_search: None,
            fail_narrowed: false,
            passes: vec![],
            fetched: vec![],
        }
    }
}

impl TimeBoundPasses for ModelPasses {
    type Output = Vec<Row>;
    type Error = String;

    async fn probe(&mut self) -> Result<ProbeAnswer, String> {
        match self.probe_fault {
            ProbeFault::Error => return Err("follower n2 refused the plan".to_string()),
            ProbeFault::Slow => tokio::time::sleep(Duration::from_secs(30)).await,
            _ => {}
        }
        // the stored rows of the queriers, without the offset: the best N
        let mut stored = self.engine.clone();
        stored.followers.retain(|follower| !follower.ingester);
        stored.skip = 0;
        let (rows, _) = stored.search(self.range);
        let mut values = rows.iter().map(|row| row.ts).collect::<Vec<_>>();
        if self.probe_fault == ProbeFault::TooManyRows {
            values.push(self.range.0);
        }
        Ok(ProbeAnswer {
            batches: vec![timestamps(&values)],
            partial: self.probe_fault == ProbeFault::Partial,
        })
    }

    async fn search(&mut self, pass: SearchPass) -> Result<Vec<Row>, String> {
        if let Some(change) = self.before_search.take() {
            change(&mut self.engine);
        }
        self.passes.push(pass);
        let range = match pass {
            SearchPass::Narrowed(range) => {
                if self.fail_narrowed {
                    return Err("follower n1 failed".to_string());
                }
                range
            }
            SearchPass::Whole | SearchPass::WholeAfterShortPage => self.range,
        };
        let (page, fetched) = self.engine.search(range);
        self.fetched.push(fetched);
        Ok(page)
    }

    fn rows(output: &Vec<Row>) -> usize {
        output.len()
    }
}

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

async fn drive(passes: &mut ModelPasses) -> (Vec<Row>, Report) {
    let plan = passes.engine.plan();
    run(passes, &plan, passes.range, PROBE_TIMEOUT)
        .await
        .unwrap()
}

fn rows(timestamps: impl IntoIterator<Item = i64>, first_id: u32) -> Vec<Row> {
    timestamps
        .into_iter()
        .enumerate()
        .map(|(i, ts)| Row {
            ts,
            id: first_id + i as u32,
        })
        .collect()
}

fn querier(rows: Vec<Row>) -> Follower {
    Follower {
        rows,
        ingester: false,
    }
}

fn ingester(rows: Vec<Row>) -> Follower {
    Follower {
        rows,
        ingester: true,
    }
}

/// Four followers whose files follow one another in time, LIMIT 500 ascending
/// (450 + 500 + 379 + 0 = 1,329 rows fetched for 500 returned).
fn skewed_followers_shape() -> Engine {
    Engine {
        followers: vec![
            querier(rows(1_000..1_450, 0)),
            querier(rows(2_000..2_600, 10_000)),
            querier(rows(3_000..3_379, 20_000)),
            querier(rows([], 30_000)),
        ],
        limit: 500,
        skip: 0,
        ascend: true,
        ties: Ties::LowIdFirst,
    }
}

#[tokio::test]
async fn followers_fetch_no_row_beyond_the_bound() {
    let engine = skewed_followers_shape();
    let range = (1_000, 4_000);
    let (today, fetched_today) = engine.search(range);
    assert_eq!((today.len(), fetched_today), (500, 1_329));

    let mut passes = ModelPasses::new(engine, range);
    let (page, report) = drive(&mut passes).await;
    // the same rows in the same order: no two rows share a timestamp
    assert_eq!(page, today);
    assert_eq!(report.outcome, Outcome::Applied);
    assert_eq!(report.probe_rows, 500);
    // the 500th row is the 50th of the second follower
    assert_eq!(report.bound, Some(2_049));
    assert_eq!(report.range, Some((1_000, 2_050)));
    assert_eq!(passes.passes, vec![SearchPass::Narrowed((1_000, 2_050))]);
    // 450 + 50: the third follower fetches nothing
    assert_eq!(passes.fetched, vec![500]);
}

#[tokio::test]
async fn a_range_that_cuts_through_the_rows_is_kept() {
    // the search range starts inside the first follower's rows and ends
    // inside the second's: rows outside it are never returned
    let engine = skewed_followers_shape();
    let range = (1_200, 2_300);
    let (today, _) = engine.search(range);
    let mut passes = ModelPasses::new(engine, range);
    let (page, report) = drive(&mut passes).await;
    assert_eq!(page, today);
    assert_eq!(page.first().map(|row| row.ts), Some(1_200));
    // 250 rows of the first follower, 250 of the second
    assert_eq!(report.range, Some((1_200, 2_250)));
    assert!(page.iter().all(|row| row.ts >= 1_200 && row.ts < 2_300));
}

#[tokio::test]
async fn fewer_matches_than_the_limit_run_the_search_as_today() {
    let mut engine = skewed_followers_shape();
    engine.followers.truncate(1); // 450 matches in all
    engine.followers.push(querier(vec![]));
    let range = (1_000, 4_000);
    let (today, fetched_today) = engine.search(range);
    let mut passes = ModelPasses::new(engine, range);
    let (page, report) = drive(&mut passes).await;
    assert_eq!(page, today);
    assert_eq!(page.len(), 450);
    assert_eq!(report.outcome, Outcome::FewCandidates);
    assert_eq!((report.bound, report.range), (None, None));
    assert_eq!(passes.passes, vec![SearchPass::Whole]);
    assert_eq!(passes.fetched, vec![fetched_today]);
}

#[tokio::test]
async fn exactly_the_limit_in_matches_returns_them_all() {
    let mut engine = skewed_followers_shape();
    engine.followers[1].rows.truncate(50); // 450 + 50 + 379 > 500
    engine.followers[2].rows.clear(); // 450 + 50 = 500
    let range = (1_000, 4_000);
    let (today, _) = engine.search(range);
    let mut passes = ModelPasses::new(engine, range);
    let (page, report) = drive(&mut passes).await;
    assert_eq!(page, today);
    assert_eq!(page.len(), 500);
    assert_eq!(report.outcome, Outcome::Applied);
    assert_eq!(passes.fetched, vec![500]);
}

#[tokio::test]
async fn all_matches_on_one_follower() {
    let engine = Engine {
        followers: vec![
            querier(vec![]),
            querier(rows(5_000..6_200, 0)),
            querier(vec![]),
        ],
        ..skewed_followers_shape()
    };
    let range = (1_000, 9_000);
    let (today, fetched_today) = engine.search(range);
    let mut passes = ModelPasses::new(engine, range);
    let (page, report) = drive(&mut passes).await;
    assert_eq!(page, today);
    assert_eq!(report.outcome, Outcome::Applied);
    // nothing to spare, nothing added: the follower fetches its 500 rows
    assert_eq!((fetched_today, passes.fetched), (500, vec![500]));
}

#[tokio::test]
async fn descending_keeps_the_newest_rows() {
    let engine = Engine {
        ascend: false,
        ..skewed_followers_shape()
    };
    let range = (1_000, 4_000);
    let (today, fetched_today) = engine.search(range);
    assert_eq!(fetched_today, 1_329);
    let mut passes = ModelPasses::new(engine, range);
    let (page, report) = drive(&mut passes).await;
    assert_eq!(page, today);
    assert_eq!(page.first().map(|row| row.ts), Some(3_378));
    // 379 rows of the third follower, the newest 121 of the second
    assert_eq!(report.bound, Some(2_479));
    assert_eq!(report.range, Some((2_479, 4_000)));
    assert_eq!(passes.fetched, vec![500]);
}

/// Ties at the cut: the limit ends inside a group of rows with one timestamp,
/// some in one follower and some in another. Which of them today's engine
/// returns is not determined; the narrowed search returns the determined rows
/// and fills the page from the tied group, whatever way ties are cut.
#[tokio::test]
async fn ties_at_the_cut_within_a_follower_and_across_followers() {
    for ties in [Ties::LowIdFirst, Ties::HighIdFirst] {
        for ascend in [true, false] {
            let engine = Engine {
                followers: vec![
                    // 6 rows at 500 here ...
                    querier(rows([100, 200, 500, 500, 500, 500, 500, 500, 900], 0)),
                    // ... and 4 more at 500 here
                    querier(rows([300, 500, 500, 500, 500, 800], 100)),
                    querier(rows([400, 700, 950], 200)),
                ],
                limit: 8,
                skip: 0,
                ascend,
                ties,
            };
            let range = (0, 1_000);
            let mut passes = ModelPasses::new(engine.clone(), range);
            let (page, report) = drive(&mut passes).await;
            assert_eq!(report.outcome, Outcome::Applied);
            assert_eq!(report.bound, Some(500), "{ties:?} ascend={ascend}");
            assert_eq!(page.len(), 8);
            assert!(
                is_a_page_of_todays_engine(&engine, range, &page),
                "{ties:?} ascend={ascend}: {page:?}"
            );
            // every row at the bound stays a candidate: ties are included
            let narrowed = report.range.unwrap();
            let at_bound = engine
                .matches(narrowed)
                .iter()
                .filter(|row| row.ts == 500)
                .count();
            assert_eq!(at_bound, 10);
            // the rows before the tied group are all returned
            let determined = engine
                .matches(range)
                .into_iter()
                .filter(|row| if ascend { row.ts < 500 } else { row.ts > 500 })
                .collect::<Vec<_>>();
            assert!(determined.iter().all(|row| page.contains(row)));
        }
    }
}

#[tokio::test]
async fn an_offset_returns_the_same_page() {
    // page 3 of 100 rows: the followers return 300 rows, the leader skips 200
    let engine = Engine {
        limit: 300,
        skip: 200,
        ..skewed_followers_shape()
    };
    let range = (1_000, 4_000);
    let (today, fetched_today) = engine.search(range);
    assert_eq!((today.len(), fetched_today), (100, 900));
    let mut passes = ModelPasses::new(engine, range);
    let (page, report) = drive(&mut passes).await;
    assert_eq!(page, today);
    assert_eq!(report.outcome, Outcome::Applied);
    assert_eq!(report.probe_rows, 300);
    assert_eq!(passes.fetched, vec![300]);

    // an offset with ties at both ends of the page
    for ties in [Ties::LowIdFirst, Ties::HighIdFirst] {
        let engine = Engine {
            followers: vec![
                querier(rows([1, 2, 2, 2, 5, 5, 9], 0)),
                querier(rows([2, 2, 3, 5, 5, 5, 8], 100)),
            ],
            limit: 9,
            skip: 3,
            ascend: true,
            ties,
        };
        let mut passes = ModelPasses::new(engine.clone(), (0, 10));
        let (page, report) = drive(&mut passes).await;
        assert_eq!(report.outcome, Outcome::Applied);
        assert_eq!(page.len(), 6);
        assert!(is_a_page_of_todays_engine(&engine, (0, 10), &page));
    }
}

/// The range end is "now" for many searches and the newest rows are in the
/// write-ahead log of the ingesters. The probe does not ask the ingesters; the
/// search does, as today.
#[tokio::test]
async fn rows_in_the_write_ahead_log_are_returned() {
    let mut engine = Engine {
        ascend: false,
        limit: 100,
        ..skewed_followers_shape()
    };
    // 60 rows newer than every stored row, on an ingester
    engine.followers.push(ingester(rows(3_500..3_560, 40_000)));
    let range = (1_000, 4_000);
    let (today, _) = engine.search(range);
    let mut passes = ModelPasses::new(engine, range);
    let (page, report) = drive(&mut passes).await;
    assert_eq!(page, today);
    assert_eq!(page.iter().filter(|row| row.id >= 40_000).count(), 60);
    // the bound comes from the stored rows alone: the 100th newest of them
    assert_eq!(report.bound, Some(3_279));
    assert_eq!(report.outcome, Outcome::Applied);
}

#[tokio::test]
async fn rows_that_arrive_after_the_probe_are_returned() {
    for ascend in [true, false] {
        let engine = Engine {
            ascend,
            limit: 100,
            ..skewed_followers_shape()
        };
        let range = (1_000, 4_000);
        let mut passes = ModelPasses::new(engine, range);
        // late rows on both sides of any bound, into the write-ahead log
        passes.before_search = Some(Box::new(|engine: &mut Engine| {
            engine
                .followers
                .push(ingester(rows([1_010, 1_011, 3_370, 3_371, 2_500], 50_000)));
        }));
        let (page, report) = drive(&mut passes).await;
        // what today's engine returns once the rows are there
        let (today, _) = passes.engine.search(range);
        assert_eq!(page, today, "ascend={ascend}");
        assert_eq!(report.outcome, Outcome::Applied);
        assert_eq!(page.iter().filter(|row| row.id >= 50_000).count(), 2);
    }
}

/// Rows the probe counted are gone when the search runs (a follower that
/// fails, files removed by retention): the narrowed search cannot fill the
/// page, and the search runs again as it does today.
#[tokio::test]
async fn a_short_page_runs_the_search_again_over_the_whole_range() {
    let engine = skewed_followers_shape();
    let range = (1_000, 4_000);
    let mut passes = ModelPasses::new(engine, range);
    passes.before_search = Some(Box::new(|engine: &mut Engine| {
        engine.followers[0].rows.clear();
    }));
    let (page, report) = drive(&mut passes).await;
    let (today, fetched_today) = passes.engine.search(range);
    assert_eq!(page, today);
    assert_eq!(page.len(), 500);
    assert_eq!(report.outcome, Outcome::ShortPage);
    assert_eq!(
        passes.passes,
        vec![
            SearchPass::Narrowed((1_000, 2_050)),
            SearchPass::WholeAfterShortPage
        ]
    );
    // the narrowed search fetched the 50 rows left below the bound
    assert_eq!(passes.fetched, vec![50, fetched_today]);
}

#[tokio::test]
async fn a_probe_that_fails_or_is_partial_or_wrong_runs_the_search_as_today() {
    for (fault, outcome) in [
        (ProbeFault::Error, Outcome::ProbeFailed),
        (ProbeFault::Partial, Outcome::ProbePartial),
        (ProbeFault::TooManyRows, Outcome::ProbeInvalid),
    ] {
        let engine = skewed_followers_shape();
        let range = (1_000, 4_000);
        let (today, fetched_today) = engine.search(range);
        let mut passes = ModelPasses::new(engine, range);
        passes.probe_fault = fault;
        let (page, report) = drive(&mut passes).await;
        assert_eq!(page, today, "{fault:?}");
        assert_eq!(report.outcome, outcome);
        assert_eq!(report.range, None);
        assert_eq!(passes.passes, vec![SearchPass::Whole]);
        assert_eq!(passes.fetched, vec![fetched_today]);
        assert_eq!(report.reason.is_some(), fault != ProbeFault::Partial);
    }
}

#[tokio::test]
async fn a_probe_that_does_not_answer_in_time_is_dropped() {
    let engine = skewed_followers_shape();
    let range = (1_000, 4_000);
    let (today, _) = engine.search(range);
    let mut passes = ModelPasses::new(engine, range);
    passes.probe_fault = ProbeFault::Slow;
    let plan = passes.engine.plan();
    let started = std::time::Instant::now();
    let (page, report) = run(&mut passes, &plan, range, Duration::from_millis(50))
        .await
        .unwrap();
    // the probe sleeps 30 s; the search did not wait for it
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(page, today);
    assert_eq!(report.outcome, Outcome::ProbeTimeout);
    assert_eq!(passes.passes, vec![SearchPass::Whole]);
}

#[tokio::test]
async fn a_bound_at_the_range_edge_runs_the_search_as_today() {
    // descending, and the N-th newest row sits at the range start
    let engine = Engine {
        followers: vec![querier(rows([10, 11], 0)), querier(rows([12, 13], 10))],
        limit: 4,
        skip: 0,
        ascend: false,
        ties: Ties::LowIdFirst,
    };
    let range = (10, 20);
    let mut passes = ModelPasses::new(engine, range);
    let (page, report) = drive(&mut passes).await;
    assert_eq!(page.len(), 4);
    assert_eq!(report.outcome, Outcome::NoGain);
    assert_eq!(report.bound, Some(10));
    assert_eq!(passes.passes, vec![SearchPass::Whole]);
}

#[tokio::test]
async fn an_error_of_the_search_is_returned() {
    let engine = skewed_followers_shape();
    let range = (1_000, 4_000);
    let mut passes = ModelPasses::new(engine, range);
    passes.fail_narrowed = true;
    let plan = passes.engine.plan();
    let result = run(&mut passes, &plan, range, PROBE_TIMEOUT).await;
    assert_eq!(result.err(), Some("follower n1 failed".to_string()));
    // no second attempt hides the failure
    assert_eq!(passes.passes, vec![SearchPass::Narrowed((1_000, 2_050))]);
}

// ---- the planning decision, on leader plans ----

const ORG: &str = "time_bound_plan";
const SCHEMA_TS: i64 = 1_752_660_674_351_000;
const END_TIME: i64 = 1_752_660_674_351_000;
const HOUR_MICROS: i64 = 3_600_000_000;

#[derive(Debug)]
struct TestNode {
    name: String,
    ingester: bool,
}

impl NodeInfo for TestNode {
    fn is_querier(&self) -> bool {
        !self.ingester
    }

    fn is_ingester(&self) -> bool {
        self.ingester
    }

    fn get_grpc_addr(&self) -> String {
        format!("{}:5081", self.name)
    }

    fn get_auth_token(&self) -> String {
        String::new()
    }

    fn get_name(&self) -> String {
        self.name.clone()
    }

    fn is_local(&self) -> bool {
        false
    }
}

async fn init_streams() {
    infra::db_init().await.unwrap();
    let access_logs = Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("client_ip", DataType::Utf8, true),
        Field::new("user_id", DataType::Utf8, true),
        Field::new("path", DataType::Utf8, true),
        Field::new("status", DataType::Int64, true),
    ]);
    let other = Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("user_id", DataType::Utf8, true),
        Field::new("level", DataType::Utf8, true),
    ]);
    for (stream, schema) in [("access_logs", &access_logs), ("other", &other)] {
        infra::schema::merge(ORG, stream, StreamType::Logs, schema, Some(SCHEMA_TS))
            .await
            .unwrap();
    }
}

fn search_query(sql: &str, from: i32, size: i32) -> SearchQuery {
    SearchQuery {
        sql: sql.to_string(),
        quick_mode: false,
        from,
        size,
        start_time: END_TIME - HOUR_MICROS,
        end_time: END_TIME,
        track_total_hits: false,
        query_type: "UI".to_string(),
        uses_zo_fn: false,
        query_fn: "".to_string(),
        skip_wal: false,
        action_id: "".to_string(),
        histogram_interval: 0,
        timezone: None,
        sampling_ratio: None,
    }
}

/// Plans `sql` on the leader of three queriers and one ingester exactly like
/// `run_datafusion`.
async fn plan_leader(sql: &Sql) -> Arc<dyn ExecutionPlan> {
    plan_leader_with(&Request::default(), sql).await
}

/// Plans `sql` for the request `req` on the leader of three queriers and one
/// ingester exactly like `run_datafusion`.
async fn plan_leader_with(req: &Request, sql: &Sql) -> Arc<dyn ExecutionPlan> {
    let nodes = (0..4)
        .map(|i| {
            Arc::new(TestNode {
                name: format!("n{i}"),
                ingester: i == 3,
            }) as Arc<dyn NodeInfo>
        })
        .collect::<Vec<_>>();
    let mut partitioned_file_lists = HashMap::new();
    for stream in sql.schemas.keys() {
        let lists = (0..4)
            .map(|i| if i == 3 { vec![] } else { vec![i as i64 + 1] })
            .collect::<Vec<_>>();
        partitioned_file_lists.insert(stream.clone(), lists);
    }
    let sql = Arc::new(sql.clone());
    let ctx = SearchContextBuilder::new()
        .target_partitions(8)
        .add_context(PhysicalOptimizerContext::RemoteScan(RemoteScanContext {
            nodes,
            partitioned_file_lists,
            partitioned_bloom_vers: HashMap::new(),
            context: opentelemetry::Context::current(),
            is_leader: false,
        }))
        .add_context(PhysicalOptimizerContext::StreamingAggregation(None))
        .add_context(PhysicalOptimizerContext::AggregateTopk)
        .build(req, &sql)
        .await
        .unwrap();
    register_table(&ctx, &sql).await.unwrap();
    test_cluster_role::set_multi_node(true);
    let plan = create_physical_plan(&ctx, &sql.sql).await;
    test_cluster_role::set_multi_node(false);
    plan.unwrap_or_else(|e| panic!("planning {} failed: {e}", sql.sql))
}

/// What the leader decides for a search: the plan of the search, the probe
/// statement and the plan of the probe, or why the search takes no bound.
struct Decision {
    sql: Sql,
    plan: TimeBoundPlan,
    probe: Sql,
    probe_plan: TimeBoundPlan,
}

/// The leader's decision, in the order `run_datafusion` takes it: the plan of
/// the search, the probe statement, the plan of the probe.
async fn decide(statement: &str, from: i32, size: i32) -> Result<Decision, String> {
    let sql = Sql::new(
        &search_query(statement, from, size),
        ORG,
        StreamType::Logs,
        None,
    )
    .await
    .unwrap_or_else(|e| panic!("Sql::new failed for {statement}: {e}"));
    let leader_plan = plan_leader(&sql).await;
    let shown = displayable(leader_plan.as_ref()).indent(false).to_string();
    let plan = analyze(&leader_plan).map_err(|reason| format!("{reason}\n{shown}"))?;
    let probe = probe_sql(&sql, plan.limit, plan.ascend)?;
    let leader_plan = plan_leader(&probe).await;
    let shown = displayable(leader_plan.as_ref()).indent(false).to_string();
    let probe_plan = analyze(&leader_plan)
        .map_err(|reason| format!("probe {}: {reason}\n{shown}", probe.sql))?;
    if !probe_plan.is_probe_of(&plan) {
        return Err(format!(
            "probe {} is not the search for _timestamp only: {probe_plan:?}\n{shown}",
            probe.sql
        ));
    }
    Ok(Decision {
        sql,
        plan,
        probe,
        probe_plan,
    })
}

#[tokio::test]
async fn a_top_n_by_time_with_an_index_condition_takes_a_bound() {
    init_streams().await;
    // (statement, from, size) -> (N, ascending, rows of a full page)
    let cases = [
        (
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp ASC LIMIT 500",
            0,
            -1,
            (500, true, 500),
        ),
        (
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp ASC",
            0,
            500,
            (500, true, 500),
        ),
        // no ORDER BY: the engine orders by _timestamp DESC
        (
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1'",
            0,
            100,
            (100, false, 100),
        ),
        // the third page of 100: followers return 300 rows, the leader skips 200
        (
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp DESC",
            200,
            100,
            (300, false, 100),
        ),
        (
            "SELECT client_ip, path FROM \"access_logs\" WHERE user_id = 'u1' AND client_ip = '198.51.100.1' ORDER BY _timestamp ASC",
            0,
            250,
            (250, true, 250),
        ),
        (
            "SELECT * FROM \"access_logs\" WHERE user_id IN ('u1', 'u2') ORDER BY _timestamp DESC LIMIT 150",
            0,
            -1,
            (150, false, 150),
        ),
    ];
    for (statement, from, size, (limit, ascend, full_page)) in cases {
        let decision = decide(statement, from, size)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
        let Decision {
            sql,
            plan,
            probe,
            probe_plan,
        } = decision;
        assert_eq!(
            (plan.limit, plan.ascend, plan.full_page),
            (limit, ascend, full_page),
            "{statement}"
        );
        // the probe is the same search for _timestamp only: the same N and
        // order, no offset, the same range
        assert_eq!((probe.limit, probe.offset), (limit as i64, 0));
        assert_eq!(probe.time_range, sql.time_range);
        assert_eq!(
            (probe_plan.limit, probe_plan.ascend, probe_plan.full_page),
            (limit, ascend, limit),
            "{}",
            probe.sql
        );
        // the follower takes the same condition to the index
        assert_eq!(probe_plan.condition, plan.condition, "{}", probe.sql);
        // and reads _timestamp alone: no _source, no condition column
        assert_eq!(
            probe_plan.scan_columns,
            vec!["_timestamp".to_string()],
            "{}",
            probe.sql
        );
    }
}

#[tokio::test]
async fn the_probe_statement_keeps_the_stream_and_the_condition() {
    init_streams().await;
    let Decision {
        sql, plan, probe, ..
    } = decide(
        "SELECT client_ip, path FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp DESC",
        40,
        20,
    )
    .await
    .unwrap();
    assert_eq!((plan.limit, plan.full_page), (60, 20));
    assert_eq!(
        probe.sql,
        "SELECT _timestamp FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp DESC LIMIT 60"
    );
    let probe = probe_sql(&sql, 7, true).unwrap();
    assert_eq!(
        probe.sql,
        "SELECT _timestamp FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp ASC LIMIT 7"
    );
    assert!(probe.sampling_config.is_none());
}

#[tokio::test]
async fn every_other_search_is_left_alone() {
    init_streams().await;
    let cases = [
        // no condition: nothing for the index to answer
        ("SELECT * FROM \"access_logs\"", 100),
        (
            "SELECT * FROM \"access_logs\" ORDER BY _timestamp DESC LIMIT 100",
            -1,
        ),
        // aggregations
        (
            "SELECT count(*) FROM \"access_logs\" WHERE user_id = 'u1'",
            100,
        ),
        (
            "SELECT histogram(_timestamp) AS t, count(*) AS n FROM \"access_logs\" WHERE user_id = 'u1' GROUP BY t ORDER BY t",
            100,
        ),
        (
            "SELECT path, count(*) AS n FROM \"access_logs\" WHERE user_id = 'u1' GROUP BY path ORDER BY n DESC LIMIT 10",
            -1,
        ),
        (
            "SELECT DISTINCT path FROM \"access_logs\" WHERE user_id = 'u1' LIMIT 10",
            -1,
        ),
        // ordered by another column, or by two
        (
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY status LIMIT 10",
            -1,
        ),
        (
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp DESC, path LIMIT 10",
            -1,
        ),
        // a condition the index does not answer alone
        (
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' AND length(path) > 3 ORDER BY _timestamp DESC",
            100,
        ),
        (
            "SELECT * FROM \"access_logs\" WHERE length(path) > 3 ORDER BY _timestamp DESC",
            100,
        ),
        // a condition on _timestamp next to the range of the search
        (
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' AND _timestamp > 5 ORDER BY _timestamp DESC",
            100,
        ),
        // _timestamp computed in the select list
        (
            "SELECT _timestamp + 1 AS _timestamp, path FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp DESC",
            100,
        ),
        // several streams, subqueries
        (
            "SELECT a.path FROM \"access_logs\" a JOIN \"other\" b ON a.user_id = b.user_id WHERE a.user_id = 'u1' ORDER BY a._timestamp DESC LIMIT 10",
            -1,
        ),
        (
            "SELECT * FROM \"access_logs\" WHERE user_id IN (SELECT user_id FROM \"other\" WHERE level = 'error') ORDER BY _timestamp DESC LIMIT 10",
            -1,
        ),
        (
            "SELECT * FROM (SELECT * FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp DESC LIMIT 5) ORDER BY _timestamp DESC LIMIT 100",
            -1,
        ),
        (
            "SELECT _timestamp, user_id FROM \"access_logs\" WHERE user_id = 'u1' UNION ALL SELECT _timestamp, user_id FROM \"other\" WHERE user_id = 'u1' ORDER BY _timestamp DESC LIMIT 10",
            -1,
        ),
    ];
    for (statement, size) in cases {
        let decision = decide(statement, 0, size).await;
        assert!(
            decision.is_err(),
            "{statement} takes a time bound: {:?}",
            decision.map(|decision| decision.plan)
        );
    }
}

/// The follower plan of the leader plan of `sql` for the time range `range`,
/// and the messages its four followers are sent, without the plan bytes (the
/// serialized follower plan).
async fn follower_requests(
    sql: &Sql,
    range: (i64, i64),
) -> (String, Vec<proto::cluster_rpc::FlightSearchRequest>) {
    let req = Request {
        time_range: Some(range),
        ..Request::default()
    };
    let plan = plan_leader_with(&req, sql).await;
    let mut node = &plan;
    let remote = loop {
        if let Some(remote) = node.downcast_ref::<RemoteScanExec>() {
            break remote;
        }
        node = node.children()[0];
    };
    let follower_plan = displayable(remote.children()[0].as_ref())
        .indent(false)
        .to_string();
    let requests = (0..4)
        .map(|partition| {
            let mut request = proto::cluster_rpc::FlightSearchRequest::from(
                remote.flight_search_request(partition),
            );
            let search_info = request.search_info.as_mut().unwrap();
            assert!(!search_info.plan.is_empty());
            search_info.plan.clear();
            request
        })
        .collect();
    (follower_plan, requests)
}

/// What the followers are sent. The narrowed search is the search with
/// another time range in its request: the plan, the files and every other
/// field are those of the search over the whole range, so a follower serves
/// it like any search.
#[tokio::test]
async fn the_narrowed_search_is_the_same_request_with_another_time_range() {
    init_streams().await;
    for (statement, ascend) in [
        (
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp ASC",
            true,
        ),
        ("SELECT * FROM \"access_logs\" WHERE user_id = 'u1'", false),
    ] {
        let sql = Sql::new(
            &search_query(statement, 100, 400),
            ORG,
            StreamType::Logs,
            None,
        )
        .await
        .unwrap();
        let whole = sql.time_range;
        let narrowed = narrow(whole, whole.0 + HOUR_MICROS / 2, ascend)
            .unwrap()
            .unwrap();
        let (whole_plan, whole_requests) = follower_requests(&sql, whole).await;
        let (narrowed_plan, narrowed_requests) = follower_requests(&sql, narrowed).await;
        assert_eq!(narrowed_plan, whole_plan, "{statement}");
        assert_eq!(narrowed_requests.len(), whole_requests.len());
        for (mut request, whole_request) in narrowed_requests.into_iter().zip(whole_requests) {
            let search_info = request.search_info.as_mut().unwrap();
            let whole_info = whole_request.search_info.as_ref().unwrap();
            assert_eq!(
                (search_info.start_time, search_info.end_time),
                narrowed,
                "{statement}"
            );
            assert_eq!((whole_info.start_time, whole_info.end_time), whole);
            // with the range put back, the two messages are one
            (search_info.start_time, search_info.end_time) = whole;
            assert_eq!(request, whole_request, "{statement}");
        }
    }
}

#[tokio::test]
async fn a_single_node_plan_is_left_alone() {
    init_streams().await;
    // the single all-roles node sends its whole plan to itself: there is no
    // leader merge over several followers
    let sql = Sql::new(
        &search_query(
            "SELECT * FROM \"access_logs\" WHERE user_id = 'u1' ORDER BY _timestamp DESC",
            0,
            100,
        ),
        ORG,
        StreamType::Logs,
        None,
    )
    .await
    .unwrap();
    let nodes = vec![Arc::new(TestNode {
        name: "n0".to_string(),
        ingester: false,
    }) as Arc<dyn NodeInfo>];
    let mut partitioned_file_lists = HashMap::new();
    for stream in sql.schemas.keys() {
        partitioned_file_lists.insert(stream.clone(), vec![vec![1_i64]]);
    }
    let sql = Arc::new(sql);
    let ctx = SearchContextBuilder::new()
        .target_partitions(8)
        .add_context(PhysicalOptimizerContext::RemoteScan(RemoteScanContext {
            nodes,
            partitioned_file_lists,
            partitioned_bloom_vers: HashMap::new(),
            context: opentelemetry::Context::current(),
            is_leader: false,
        }))
        .add_context(PhysicalOptimizerContext::StreamingAggregation(None))
        .add_context(PhysicalOptimizerContext::AggregateTopk)
        .build(&Request::default(), &sql)
        .await
        .unwrap();
    register_table(&ctx, &sql).await.unwrap();
    let plan = create_physical_plan(&ctx, &sql.sql).await.unwrap();
    assert!(analyze(&plan).is_err());
}

#[tokio::test]
async fn statements_the_probe_cannot_be_written_for_are_refused() {
    init_streams().await;
    for statement in [
        "SELECT path, count(*) AS n FROM \"access_logs\" WHERE user_id = 'u1' GROUP BY path",
        "SELECT DISTINCT path FROM \"access_logs\" WHERE user_id = 'u1'",
        "SELECT a.path FROM \"access_logs\" a JOIN \"other\" b ON a.user_id = b.user_id",
        "SELECT _timestamp, user_id FROM \"access_logs\" UNION ALL SELECT _timestamp, user_id FROM \"other\"",
        "WITH c AS (SELECT * FROM \"access_logs\" WHERE user_id = 'u1') SELECT * FROM c",
        "SELECT * FROM (SELECT * FROM \"access_logs\" WHERE user_id = 'u1') AS s",
    ] {
        let sql = Sql::new(
            &search_query(statement, 0, 100),
            ORG,
            StreamType::Logs,
            None,
        )
        .await
        .unwrap_or_else(|e| panic!("Sql::new failed for {statement}: {e}"));
        assert!(probe_sql(&sql, 100, false).is_err(), "{statement}");
    }
}
