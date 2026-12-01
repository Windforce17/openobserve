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

//! Read-ahead for the docs-column string equality top-N
//! (`VixDocs::eq_string_top_n`).
//!
//! A top-N over proven row regions is a sequence of filtered Vortex scans
//! (one per row window, per region), each run to completion before the
//! next, and a scan asks for the timestamp leaf of a split only after its
//! predicate leaf has been evaluated: over a ranged blob the leaves reach
//! the range source one round trip after another, and every scan reads the
//! zone statistics of the columns it filters on again. The segments
//! a row window needs are known beforehand, from the footer
//! (`blob_column_leaves_and_aux`) and from the statistics pruning the scans
//! run before they read (`eq_string_unpruned_rows`), so this module fetches
//! them ahead in one round trip (`fetch_many_sparse` batches issued
//! together) and registers them as the blob's [`PrefetchedWindows`]; the
//! scans that follow find their reads there.
//!
//! The bytes are operation-scoped, never reader state: they are held until
//! the evaluation ends or until a later window needs the room, bounded by
//! `max_bytes`, and reserved through `ReaderMemory` like every other
//! prefetch. Admission is optional growth: when the evaluation memory pool
//! declines it, or a batch fails for any reason other than cancellation, the
//! read-ahead switches off and the scans read through the IO bridge exactly
//! as they did before this module existed.

use std::{collections::HashSet, ops::Range, sync::Arc};

use bytes::{Bytes, BytesMut};

use crate::{
    container::{BlobHandle, blob_column_leaves_and_aux, eq_string_unpruned_rows},
    error::{Result, VixError},
    reader::{PendingMemory, RETAINED_BYTES_OVERHEAD, ReaderMemory},
    source::{PrefetchScope, PrefetchedWindows, RangedBlob, check_read_cancelled},
    writer::TIMESTAMP_COL_NAME,
};

/// Bytes one evaluation holds ahead of its scans. A narrow predicate
/// column and the timestamp column of a file of a few million rows are a
/// few megabytes together and fit at once; a wider column is read in
/// consecutive row windows of at most this size.
pub(crate) const EQ_AHEAD_MAX_BYTES: usize = 32 << 20;

/// Largest payload of one fetch batch (a quarter of the bound when that is
/// less). The fetch layer admits a batch through its byte gate as a whole
/// (payload plus the gaps it bridges) for as long as the batch is in
/// flight, and refuses one larger than the gate, so a batch stays well
/// below the gate (sized automatically it is at least 16 MiB). The batches
/// of one step are issued together and queue on that gate.
const EQ_AHEAD_BATCH_BYTES: u64 = 8 << 20;

/// Gap the fetch layer may bridge between two wanted leaves. The leaves of
/// one column are contiguous inside a row group and far apart across row
/// groups, so a small bound merges neighbours without ever paying for the
/// columns stored between two row groups.
const EQ_AHEAD_GAP_BYTES: u64 = 64 << 10;

struct Leaf {
    rows: Range<u64>,
    /// Absolute byte window in the source object.
    bytes: Range<u64>,
    /// The statistics rule the predicate out for every row of the leaf: no
    /// scan reads it.
    pruned: bool,
    held: bool,
}

impl Leaf {
    fn len(&self) -> u64 {
        self.bytes.end - self.bytes.start
    }
}

/// A zone statistics segment of a column the filter names: the pruning of
/// every scan reads it.
struct Stats {
    /// Absolute byte window in the source object.
    bytes: Range<u64>,
    /// The bytes once fetched. They stay for the life of the read-ahead and
    /// are registered again after a release.
    data: Option<Bytes>,
}

/// Whether the footer bytes an open of `blob` retained cover `range`: a
/// scan reads it from there, not from the source.
fn footer_serves(blob: &RangedBlob, range: &Range<u64>) -> bool {
    if !blob.footer_cached() {
        return false;
    }
    let window = blob.footer_window();
    window.start <= range.start && range.end <= window.end
}

pub(crate) struct EqReadAhead<'a> {
    blob: &'a RangedBlob,
    memory: Arc<ReaderMemory>,
    /// Statistics segments the scans read from the source.
    stats: Vec<Stats>,
    /// Their total size: part of the bound whether fetched yet or not.
    stats_bytes: u64,
    stats_reservation: Option<PendingMemory>,
    /// Leaf tables of the columns the scans read (the predicate column,
    /// then `_timestamp`), each in row order.
    columns: Vec<Vec<Leaf>>,
    max_bytes: u64,
    batch_bytes: u64,
    held_bytes: u64,
    /// Registration of `windows` for the blob's reads on this thread.
    scope: Option<PrefetchScope>,
    windows: Arc<PrefetchedWindows>,
    reservation: Option<PendingMemory>,
    off: bool,
}

impl<'a> EqReadAhead<'a> {
    /// A read-ahead for the scans of `column = needle` (within `ts_range`)
    /// over `blob`, or `None` when there is nothing to plan: the blob is in
    /// memory, `max_bytes` is zero, a column's layout is outside what
    /// `blob_column_leaves_and_aux` maps or has auxiliary segments other
    /// than zone statistics, or the statistics alone take half the bound.
    /// The scans then run as they always did.
    pub(crate) fn new(
        blob: &'a BlobHandle,
        memory: &Arc<ReaderMemory>,
        column: &str,
        needle: &str,
        ts_range: Option<(i64, i64)>,
        max_bytes: usize,
    ) -> Result<Option<Self>> {
        let BlobHandle::Ranged(ranged) = blob else {
            return Ok(None);
        };
        if max_bytes == 0 {
            return Ok(None);
        }
        // The scans open the same footer and statistics: a failure here is
        // theirs to report, the evaluation only loses its read-ahead.
        let unavailable = |what: &str, error: VixError| {
            log::warn!(
                "vix docs equality: no read-ahead for {}, {what} failed: {error}",
                ranged.source.describe()
            );
        };
        // Each column with whether the scans prune on its statistics.
        let mut columns = vec![(column, true)];
        if column != TIMESTAMP_COL_NAME {
            columns.push((TIMESTAMP_COL_NAME, ts_range.is_some()));
        }
        let blob_len = ranged.range.end - ranged.range.start;
        // Row order and in-blob windows are what the planning below relies
        // on; anything else is a layout it cannot serve.
        let in_blob = |bytes: &Range<u64>| bytes.start <= bytes.end && bytes.end <= blob_len;
        let absolute =
            |bytes: &Range<u64>| ranged.range.start + bytes.start..ranged.range.start + bytes.end;
        let mut tables = Vec::with_capacity(columns.len());
        let mut stats = Vec::new();
        for (column, prunes) in columns {
            let (leaves, segments) = match blob_column_leaves_and_aux(blob, column) {
                Ok(Some(found)) => found,
                Ok(None) => return Ok(None),
                Err(VixError::Cancelled) => return Err(VixError::Cancelled),
                Err(error) => {
                    unavailable("the leaf map", error);
                    return Ok(None);
                }
            };
            let mut table = Vec::with_capacity(leaves.len());
            let mut rows_end = 0u64;
            for leaf in leaves {
                if leaf.rows.start > leaf.rows.end
                    || leaf.rows.end < rows_end
                    || !in_blob(&leaf.bytes)
                {
                    return Ok(None);
                }
                rows_end = leaf.rows.end;
                table.push(Leaf {
                    rows: leaf.rows,
                    bytes: absolute(&leaf.bytes),
                    pruned: false,
                    held: false,
                });
            }
            tables.push(table);
            for segment in segments {
                // Which scans read another auxiliary segment (dictionary
                // values of a layout-level dictionary), and when, is not
                // planned here: such a column keeps the scans on their own.
                if segment.kind.as_ref() != "zones" || !in_blob(&segment.bytes) {
                    log::debug!(
                        "vix docs equality: no read-ahead for {}, column {column} has a {} \
                         segment",
                        ranged.source.describe(),
                        segment.kind
                    );
                    return Ok(None);
                }
                // Statistics of a column the filter does not name are never
                // read.
                if segment.bytes.is_empty() || !prunes {
                    continue;
                }
                stats.push(Stats {
                    bytes: absolute(&segment.bytes),
                    data: None,
                });
            }
        }
        // The open kept the end of the blob, and with it the statistics of
        // a small one: the scans read those without the source.
        stats.retain(|stats| !footer_serves(ranged, &stats.bytes));
        let max_bytes = max_bytes as u64;
        let stats_bytes: u64 = stats
            .iter()
            .map(|stats| stats.bytes.end - stats.bytes.start)
            .sum();
        // They are held for every scan: the leaves keep most of the bound.
        if stats_bytes > max_bytes / 2 {
            return Ok(None);
        }
        let windows = PrefetchedWindows::new();
        let mut ahead = Self {
            blob: ranged,
            memory: Arc::clone(memory),
            stats,
            stats_bytes,
            stats_reservation: None,
            columns: tables,
            max_bytes,
            batch_bytes: (max_bytes / 4).clamp(1, EQ_AHEAD_BATCH_BYTES),
            held_bytes: 0,
            scope: Some(ranged.prefetch_scope(Arc::clone(&windows))),
            windows,
            reservation: None,
            off: false,
        };
        // The statistics first, once: the pruning below reads them, and so
        // does the pruning of every scan.
        match ahead.fetch(&[]) {
            Ok(true) => {}
            Ok(false) => {
                log::debug!(
                    "vix docs equality: no memory to read the statistics of {} ahead",
                    ranged.source.describe()
                );
                return Ok(None);
            }
            Err(VixError::Cancelled) => return Err(VixError::Cancelled),
            Err(error) => {
                unavailable("reading the statistics", error);
                return Ok(None);
            }
        }
        let unpruned = match ahead.scan(|| eq_string_unpruned_rows(blob, column, needle, ts_range))
        {
            Ok(rows) => rows,
            Err(VixError::Cancelled) => return Err(VixError::Cancelled),
            Err(error) => {
                unavailable("statistics pruning", error);
                return Ok(None);
            }
        };
        for leaf in ahead.columns.iter_mut().flatten() {
            let next = unpruned.partition_point(|rows| rows.end <= leaf.rows.start);
            leaf.pruned = unpruned
                .get(next)
                .is_none_or(|rows| rows.start >= leaf.rows.end);
        }
        Ok(Some(ahead))
    }

    /// Whether the read-ahead gave up (admission declined or a batch
    /// failed): every scan then reads through the IO bridge on its own.
    pub(crate) fn is_off(&self) -> bool {
        self.off
    }

    /// Run one scan of rows this read-ahead admitted. Vortex may merge only
    /// touching segments while the overlay is in use: a read coalesced
    /// across a gap would leave the fetched windows and reach the source
    /// again.
    pub(crate) fn scan<T>(&self, work: impl FnOnce() -> T) -> T {
        if self.off {
            work()
        } else {
            crate::source::with_exact_range_reads(work)
        }
    }

    /// Widen `window`, which lies inside `region` and touches its scan
    /// frontier (the region end when `from_end`), on its far side as far as
    /// the scan needs no further leaf of either column: the leaves the
    /// window ends in are fetched whole, so the rows they hold beyond it
    /// cost no further bytes.
    pub(crate) fn align(
        &self,
        window: Range<u64>,
        region: &Range<u64>,
        from_end: bool,
    ) -> Range<u64> {
        if self.off || window.is_empty() {
            return window;
        }
        if from_end {
            // The leaf holding the first row of the window, per column: the
            // latest of their starts is where the next leaf would begin.
            let mut start = region.start;
            for leaves in &self.columns {
                let first = leaves.partition_point(|leaf| leaf.rows.end <= window.start);
                start = start.max(match leaves.get(first) {
                    Some(leaf) if leaf.rows.start < window.start => leaf.rows.start,
                    _ => window.start,
                });
            }
            start.min(window.start)..window.end
        } else {
            let last_row = window.end - 1;
            let mut end = region.end;
            for leaves in &self.columns {
                let first = leaves.partition_point(|leaf| leaf.rows.end <= last_row);
                end = end.min(match leaves.get(first) {
                    Some(leaf) if leaf.rows.start <= last_row && leaf.rows.end > window.end => {
                        leaf.rows.end
                    }
                    _ => window.end,
                });
            }
            window.start..end.max(window.end)
        }
    }

    /// Make the leaves of the row ranges in `want` resident and return, for
    /// each of them, the part the caller may scan now: all of it when the
    /// byte bound allows, otherwise the part next to its scan frontier (its
    /// end when `from_end`, its start otherwise) whose leaves fit, and
    /// nothing for the ranges after a cut. At least one non-empty range is
    /// granted whenever `want` has one, so a caller that scans what it was
    /// granted and asks again for the rest always terminates.
    ///
    /// Everything granted by one call must be scanned before the next call:
    /// when the bound leaves no room for the next step, the bytes held so
    /// far are released first.
    pub(crate) fn admit(&mut self, want: &[Range<u64>], from_end: bool) -> Result<Vec<Range<u64>>> {
        if self.off {
            return Ok(want.to_vec());
        }
        check_read_cancelled()?;
        if want.iter().all(Range::is_empty) {
            return Ok(want.to_vec());
        }
        let (mut granted, mut picked) = self.plan(want, from_end, false);
        if granted.iter().all(Range::is_empty) {
            // No room for even one step: the windows scanned so far are
            // done, release them and plan against the whole bound. A single
            // step larger than the bound is admitted alone.
            self.release();
            (granted, picked) = self.plan(want, from_end, false);
            if granted.iter().all(Range::is_empty) {
                (granted, picked) = self.plan(want, from_end, true);
            }
        }
        if picked.is_empty() {
            return Ok(granted);
        }
        match self.fetch(&picked) {
            Ok(true) => Ok(granted),
            Ok(false) => {
                log::debug!(
                    "vix docs equality: no memory to read {} leaves of {} ahead, scans read on \
                     their own",
                    picked.len(),
                    self.blob.source.describe()
                );
                self.switch_off();
                Ok(want.to_vec())
            }
            Err(VixError::Cancelled) => Err(VixError::Cancelled),
            // Reading ahead is an optimization, never a new way to fail: the
            // scans read the same ranges themselves and report what they see.
            Err(error) => {
                log::warn!(
                    "vix docs equality: reading {} leaves of {} ahead failed, scans read on \
                     their own: {error}",
                    picked.len(),
                    self.blob.source.describe()
                );
                self.switch_off();
                Ok(want.to_vec())
            }
        }
    }

    /// One planning pass: grants per wanted range and the `(column, leaf)`
    /// pairs to fetch for them. `force` admits the first step of the first
    /// non-empty range whatever it costs.
    fn plan(
        &self,
        want: &[Range<u64>],
        from_end: bool,
        force: bool,
    ) -> (Vec<Range<u64>>, Vec<(usize, usize)>) {
        let mut left = self
            .max_bytes
            .saturating_sub(self.stats_bytes)
            .saturating_sub(self.held_bytes);
        let mut picked: Vec<(usize, usize)> = Vec::new();
        // A leaf may lie under several steps (the two columns cut their
        // rows differently) and under the windows of two regions.
        let mut seen: HashSet<(usize, usize)> = HashSet::new();
        let mut granted = Vec::with_capacity(want.len());
        let mut cut = false;
        let mut must_take = force;
        for range in want {
            let frontier = if from_end { range.end } else { range.start };
            if range.is_empty() || cut {
                granted.push(frontier..frontier);
                continue;
            }
            // Row positions where the set of leaves under the scan changes.
            let mut edges: Vec<u64> = vec![range.start, range.end];
            for leaves in &self.columns {
                let first = leaves.partition_point(|leaf| leaf.rows.end <= range.start);
                for leaf in leaves[first..]
                    .iter()
                    .take_while(|leaf| leaf.rows.start < range.end)
                {
                    for edge in [leaf.rows.start, leaf.rows.end] {
                        if range.start < edge && edge < range.end {
                            edges.push(edge);
                        }
                    }
                }
            }
            edges.sort_unstable();
            edges.dedup();
            let mut steps: Vec<Range<u64>> =
                edges.windows(2).map(|pair| pair[0]..pair[1]).collect();
            if from_end {
                steps.reverse();
            }
            let mut reach = frontier;
            for step in steps {
                let mut cost = 0u64;
                let mut new: Vec<(usize, usize)> = Vec::new();
                for (column, leaves) in self.columns.iter().enumerate() {
                    let first = leaves.partition_point(|leaf| leaf.rows.end <= step.start);
                    for (offset, leaf) in leaves[first..]
                        .iter()
                        .enumerate()
                        .take_while(|(_, leaf)| leaf.rows.start < step.end)
                    {
                        let id = (column, first + offset);
                        if leaf.held || leaf.pruned || leaf.rows.is_empty() || seen.contains(&id) {
                            continue;
                        }
                        cost += leaf.len();
                        new.push(id);
                    }
                }
                if cost > left && !must_take {
                    cut = true;
                    break;
                }
                must_take = false;
                left = left.saturating_sub(cost);
                seen.extend(new.iter().copied());
                picked.extend(new);
                reach = if from_end { step.start } else { step.end };
            }
            granted.push(if from_end {
                reach..range.end
            } else {
                range.start..reach
            });
        }
        (granted, picked)
    }

    /// Fetch the picked leaves, together with the statistics segments not
    /// held yet, and register them. `Ok(false)` = the memory pool declined
    /// the growth.
    fn fetch(&mut self, picked: &[(usize, usize)]) -> Result<bool> {
        let aux: Vec<usize> = self
            .stats
            .iter()
            .enumerate()
            .filter(|(_, stats)| stats.data.is_none())
            .map(|(index, _)| index)
            .collect();
        let mut ranges: Vec<Range<u64>> = picked
            .iter()
            .map(|&(column, leaf)| self.columns[column][leaf].bytes.clone())
            .filter(|range| !range.is_empty() && !footer_serves(self.blob, range))
            .chain(aux.iter().map(|&index| self.stats[index].bytes.clone()))
            .collect();
        if ranges.is_empty() {
            for &(column, leaf) in picked {
                self.columns[column][leaf].held = true;
            }
            return Ok(true);
        }
        ranges.sort_unstable_by_key(|range| (range.start, range.end));
        ranges.dedup();
        let new_bytes: u64 = ranges.iter().map(|range| range.end - range.start).sum();
        let aux_new: u64 = aux
            .iter()
            .map(|&index| self.stats[index].bytes.end - self.stats[index].bytes.start)
            .sum();
        // Gaps the fetch layer may bridge: they arrive inside its buffers.
        let bridged: u64 = ranges
            .windows(2)
            .map(|pair| pair[1].start.saturating_sub(pair[0].end))
            .filter(|&gap| gap <= EQ_AHEAD_GAP_BYTES)
            .sum();
        let (Ok(new), Ok(aux_new), Ok(held), Ok(bridged)) = (
            usize::try_from(new_bytes),
            usize::try_from(aux_new),
            usize::try_from(self.held_bytes.saturating_add(self.stats_bytes)),
            usize::try_from(bridged),
        ) else {
            return Ok(false);
        };
        let reserve = |bytes: usize| {
            self.memory
                .try_reserve_with(bytes, crate::source::try_check_read_memory)
        };
        // Retained: the windows themselves; a statistics segment twice, as
        // its own copy and inside the window it is merged into. Transient:
        // the fetched buffers (segments plus bridged gaps) while they are
        // copied into windows, and the window set rebuilding a neighbour it
        // already holds, which at worst is everything held.
        let leaves = new.saturating_sub(aux_new);
        let Some(retained) = reserve(leaves.saturating_add(
            (ranges.len().saturating_sub(aux.len())).saturating_mul(RETAINED_BYTES_OVERHEAD),
        ))?
        else {
            return Ok(false);
        };
        let Some(aux_retained) = reserve(
            aux_new
                .saturating_mul(2)
                .saturating_add(aux.len().saturating_mul(RETAINED_BYTES_OVERHEAD)),
        )?
        else {
            return Ok(false);
        };
        let Some(_transient) = reserve(new.saturating_add(bridged).saturating_add(held))? else {
            return Ok(false);
        };
        let fetched = self.fetch_ranges(&ranges)?;
        // Stitch touching leaves into one window per run before they are
        // registered: one copy, instead of the window set rebuilding a
        // growing neighbour for every leaf added to it. The copy also
        // detaches the leaves from the fetch layer's coalesced buffers,
        // which hold the bridged gaps too.
        let mut run: Option<(Range<u64>, BytesMut)> = None;
        for (range, bytes) in ranges.iter().zip(fetched) {
            let mut statistics: Option<Bytes> = None;
            for &index in &aux {
                if self.stats[index].bytes == *range {
                    let data = statistics.get_or_insert_with(|| Bytes::copy_from_slice(&bytes));
                    self.stats[index].data = Some(data.clone());
                }
            }
            if let Some(data) = statistics {
                self.windows.add(range.clone(), data)?;
                continue;
            }
            match run.as_mut() {
                Some((window, data)) if range.start <= window.end => {
                    if range.end > window.end {
                        data.extend_from_slice(&bytes[(window.end - range.start) as usize..]);
                        window.end = range.end;
                    }
                }
                _ => {
                    if let Some((window, data)) = run.take() {
                        self.windows.add(window, data.freeze())?;
                    }
                    let mut data = BytesMut::with_capacity(bytes.len());
                    data.extend_from_slice(&bytes);
                    run = Some((range.clone(), data));
                }
            }
        }
        if let Some((window, data)) = run.take() {
            self.windows.add(window, data.freeze())?;
        }
        for &(column, leaf) in picked {
            self.columns[column][leaf].held = true;
        }
        self.held_bytes += leaves as u64;
        self.reservation = Some(match self.reservation.take() {
            Some(previous) => previous.merge(retained),
            None => retained,
        });
        self.stats_reservation = Some(match self.stats_reservation.take() {
            Some(previous) => previous.merge(aux_retained),
            None => aux_retained,
        });
        Ok(true)
    }

    /// The bytes of `ranges` (sorted): what the source already holds is
    /// taken as it is, the rest goes out as gap-bounded `fetch_many_sparse`
    /// batches of at most `batch_bytes`, all issued together.
    fn fetch_ranges(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let source = self.blob.source.as_ref();
        let mut out: Vec<Option<Bytes>> = ranges
            .iter()
            .map(|range| source.resident(range.clone()))
            .collect();
        let mut batches: Vec<Vec<Range<u64>>> = Vec::new();
        let mut payload = 0u64;
        for (range, _) in ranges
            .iter()
            .zip(&out)
            .filter(|(_, resident)| resident.is_none())
        {
            let len = range.end - range.start;
            match batches.last_mut() {
                Some(batch) if payload + len <= self.batch_bytes => {
                    payload += len;
                    batch.push(range.clone());
                }
                _ => {
                    payload = len;
                    batches.push(vec![range.clone()]);
                }
            }
        }
        if !batches.is_empty() {
            let mut fetched = crate::source::block_fetch_many_sparse_batches(
                source,
                batches,
                EQ_AHEAD_GAP_BYTES,
            )?
            .into_iter()
            .flatten();
            for slot in out.iter_mut().filter(|slot| slot.is_none()) {
                *slot = fetched.next();
            }
        }
        out.into_iter()
            .zip(ranges)
            .map(|(bytes, range)| match bytes {
                Some(bytes) if bytes.len() as u64 == range.end - range.start => Ok(bytes),
                _ => Err(VixError::Malformed(format!(
                    "read-ahead of {range:?} returned a different length"
                ))),
            })
            .collect()
    }

    /// Drop every leaf window held; the leaves count as unread again. The
    /// statistics stay.
    fn release(&mut self) {
        if self.held_bytes == 0 {
            return;
        }
        // The old registration restores its predecessor when dropped, so it
        // has to go before the new one is installed.
        self.scope = None;
        self.windows = PrefetchedWindows::new();
        self.scope = Some(self.blob.prefetch_scope(Arc::clone(&self.windows)));
        self.reservation = None;
        self.held_bytes = 0;
        for leaf in self.columns.iter_mut().flatten() {
            leaf.held = false;
        }
        for stats in &mut self.stats {
            // One that cannot be registered again is fetched again with the
            // next batch.
            if let Some(data) = stats.data.take()
                && self.windows.add(stats.bytes.clone(), data.clone()).is_ok()
            {
                stats.data = Some(data);
            }
        }
    }

    fn switch_off(&mut self) {
        self.scope = None;
        self.windows = PrefetchedWindows::new();
        self.reservation = None;
        self.stats_reservation = None;
        self.held_bytes = 0;
        for stats in &mut self.stats {
            stats.data = None;
        }
        self.off = true;
    }
}
