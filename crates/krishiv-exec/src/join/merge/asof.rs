// SPDX-License-Identifier: Apache-2.0
//! The as-of merge (Spark 4.3's `SortMergeAsOfJoinExec`): within a key's group, each left row
//! takes the nearest right row by the as-of column, among those the residual keeps.
//!
//! Both inputs are sorted on the keys, then the as-of column ascending with NULLs first, so a
//! key's left rows arrive in as-of order and its group (the right rows, buffered or spilled as
//! for any merge) is in as-of order too. A row whose as-of value is NULL never matches: a left
//! one is unmatched, a right one is skipped.
//!
//! Without a residual the group is walked once (two pointers), whatever the number of left
//! batches its key spans: the position, and backward's candidate, carry from one left batch of the
//! key to the next ([`AsOfCursor`]). Backward (`L >= R`, `L > R`) keeps the last right row that
//! passes the next left row and gives it to every left row it passes; forward (`L <= R`, `L < R`)
//! gives each left row the first right row that passes it. Ties follow the sort: backward takes
//! the last of equal right values, forward the first, as Spark's scanner does.
//!
//! With a residual the nearest passing row may be any row the comparison allows, so pairs are
//! evaluated ([`PAIR_BATCH`] at a time) and each left batch of the key reads the group again, as
//! the plain merge's residual pairs do. Forward emits a left row at its first passing pair, as
//! Spark stops at it. Backward evaluates every pair the comparison allows and emits a row once a
//! right row is past its value; the best rows of the rows still open are copied out of each read
//! chunk, reserved ([`Merge::as_of_compact`]). Values compare by their sort rows (canonical floats;
//! structs and arrays in Spark's order). Forward, Spark 4.3.0's `findBestForwardNearest`
//! evaluates the residual up to the row that ends its scan, the first passing pair whose distance
//! does not improve (the next passing pair after the match), and on no later row. A residual that
//! may raise ([`AsOfChecks::residual_raises`]) keeps a matched row waiting for that pair, and a
//! batch whose residual raises is evaluated again in rounds of each live row's next pair only, so
//! a residual raises here where it raises in Spark (session tests
//! `a_residual_raising_on_sparks_stopping_row_raises`,
//! `a_residual_raising_past_sparks_stopping_row_does_not_raise`,
//! `sparks_stopping_row_in_the_next_pair_batch`, `rounds_after_a_raising_batch_follow_each_left_row`).
//! When several rows raise, the earliest round's error is reported, where Spark reports the first
//! left row's in sort order: the class differs only for a residual with two sub-expressions that
//! raise different errors on different rows.
//!
//! When the comparison casts an operand in a way that does not keep its order (`INT >= STRING`),
//! each input sorts by its operand as written ([`AsOfMergeSpec::sort`], Spark's
//! `matchSortExpressions`) and the as-of columns, the comparison's values, are no longer in order:
//! then each left row reads its group from the first row, as Spark's `findBestBackward` does
//! ([`Merge::as_of_scan`]; backward only, the planner refuses forward). Each right row costs the
//! left rows still open, not the slice's width. Spark casts the values per pair, so there the
//! values below the sorts are try-mode casts, and a value whose cast failed raises its ANSI error
//! ([`AsOfMergeSpec::left_cast`], [`AsOfMergeSpec::right_cast`]) only where Spark's scan would
//! compare it: a left one at its first right row, a right one when the scan reaches it with a
//! left row open; never past where the scan stops, nor in a group no left row reads.
//!
//! Forward on `TIMESTAMP` values in a session zone whose local time runs backwards (a DST
//! fallback), Spark 4.3.0 ranks the passing rows by `R - L` over local date-times and keeps a row
//! while the next passing one is strictly nearer ([`AsOfMergeSpec::local_zone`]): from its first
//! passing row a left row moves on while the next passing row's local time is strictly smaller
//! ([`Merge::as_of_descend`]; with a residual, a matched row waits for its next passing pair).
//! The Connect form's `min_by` takes the passing row of the smallest local distance in both
//! directions: the merge keeps the nearest instant and raises on a match an instant beyond a
//! fallback could undercut ([`AsOfMerge::turns_back`]), so a join runs away from a fallback.
//!
//! Spark's distance ([`AsOfDistance`], planned only when it may raise) is evaluated where Spark
//! evaluates it, over a narrow batch of the columns it reads. SQL (Spark's scan): forward only,
//! on a left row's match and its next passing row; a run of left rows matched at one right row
//! checks its first row only (its `R - L` is the largest of the run). Connect (Spark's
//! `RewriteAsOfJoin`, `min_by` over every passing right row): every passing pair, both
//! directions. Without a residual the farthest pair of a key decides (the distance only grows
//! away from the match): backward its last matched left row with the first right row that passed
//! one, forward its first matched left row with the group's last right row (the group is read to
//! its end); with a residual every passing pair is checked. Backward's first passing right row
//! is kept for the whole key, so one read chunk stays alive beside the one being read, as the
//! candidate's does (unreserved when the group is spilled; one chunk, not one per left row).

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::{Array, RecordBatch, TimestampMicrosecondArray};
use arrow_row::Rows;
use arrow_schema::{DataType, Schema, SchemaRef, TimeUnit};
use krishiv_common::error::KrishivError;
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};
use krishiv_types::batch::Batch;

use super::{Chunk, Keyed, Merge, PAIR_BATCH, Phase, gather};
use crate::error::{Result, internal};
use crate::operators::{KeyEncoder, Predicate, SortKey};

/// Which right rows an as-of merge gives a left row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AsOfMergeDirection {
    /// The greatest right value at most the left one.
    Backward,
    /// The least right value at least the left one.
    Forward,
}

/// What an as-of merge matches by: the as-of column of each input, of one type.
#[derive(Debug, Clone, PartialEq)]
pub struct AsOfMergeSpec {
    /// The left (probe) input's as-of column.
    pub left_column: usize,
    /// The right (build) input's as-of column.
    pub right_column: usize,
    /// Which right rows match.
    pub direction: AsOfMergeDirection,
    /// Whether an equal value matches.
    pub allow_exact: bool,
    /// Spark's distance (over probe then build columns; the merge checks `isnotnull` of it),
    /// planned only when it may raise: forward `R - L` on each left row's matched pair and its
    /// next passing pair, as Spark's forward scan evaluates its `orderExpression`; with
    /// [`AsOfMergeSpec::distance_on_every_pair`] (forward `R - L`, backward `L - R`) where every
    /// passing pair would raise. It raises what Spark raises there.
    pub distance: Option<crate::physical::Residual>,
    /// Spark's Connect form (`RewriteAsOfJoin`'s `min_by`): the distance of every passing pair
    /// counts, in both directions.
    pub distance_on_every_pair: bool,
    /// The columns the inputs sort by when they are not the as-of columns: Spark sorts by the
    /// operands before the comparison's coercion. `None`: both sort by their as-of column.
    pub sort: Option<AsOfSortColumns>,
    /// Out of sort order with ANSI casts (Spark's per-pair comparison, design finding 7): the
    /// comparison's cast of the left sort operand, over the probe then build columns, whose as-of
    /// column is the same cast in try mode. The scan evaluates it on a left row whose as-of value
    /// is NULL and sort value is not, when the row meets its first right row, so it raises what
    /// Spark's comparison raises there and nowhere else.
    pub left_cast: Option<crate::physical::Residual>,
    /// The same for the right sort operand: evaluated on a right row the scan reaches while a
    /// left row is undecided.
    pub right_cast: Option<crate::physical::Residual>,
    /// Forward (SQL form) on `TIMESTAMP` values in a session time zone whose local time runs
    /// backwards somewhere (a DST fallback): that zone's id. Spark 4.3.0's forward scan
    /// (`findBestForwardNearest`) ranks the passing right rows by `R - L` over local date-times
    /// and keeps a row while the next passing one is strictly nearer, so from its first passing
    /// row a left row moves on while the next passing row's local time is strictly smaller
    /// (`Merge::as_of_walk`). `None`: the first passing row.
    ///
    /// On the Connect form ([`AsOfMergeSpec::distance_on_every_pair`], both directions) Spark's
    /// `min_by` takes the passing row of the smallest local distance, which across a fallback can
    /// be another row than the nearest instant: there the merge checks each match and raises
    /// `KRISHIV_UNSUPPORTED_FEATURE` on one a row beyond a fallback could undercut
    /// (`ZoneRef::local_time_turns_back_near`), and gives Spark's row everywhere else.
    pub local_zone: Option<String>,
}

/// The checks an as-of merge evaluates, compiled ([`AsOfMergeSpec::distance`],
/// [`AsOfMergeSpec::left_cast`], [`AsOfMergeSpec::right_cast`]).
#[derive(Debug, Clone, Default)]
pub struct AsOfChecks {
    /// Spark's distance.
    pub distance: Option<AsOfDistance>,
    /// The left value's ANSI cast.
    pub left_cast: Option<AsOfDistance>,
    /// The right value's ANSI cast.
    pub right_cast: Option<AsOfDistance>,
    /// The residual may raise (`krishiv_plan::may_raise` of a conjunct). Forward (SQL form),
    /// a matched left row then waits for its next passing pair, which Spark 4.3.0's
    /// `findBestForwardNearest` evaluates the residual on before it stops.
    pub residual_raises: bool,
}

/// The columns an as-of merge's inputs sort by ([`AsOfMergeSpec::sort`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AsOfSortColumns {
    /// The left (probe) input's sort column.
    pub left: usize,
    /// The right (build) input's sort column.
    pub right: usize,
    /// Whether the as-of columns are in order in this sort (each is an order-keeping cast of its
    /// sort column): the merge then walks the group once; otherwise each left row reads its group
    /// from the first row (backward only).
    pub monotone: bool,
}

/// An as-of join's distance check compiled for the merge: Spark's `orderExpression` over a
/// narrow batch of only the columns it reads (`left_columns` of the probe input, then
/// `right_columns` of the build input, as `schema`). The merge evaluates it where Spark
/// evaluates the distance; only what it raises matters.
#[derive(Debug, Clone)]
pub struct AsOfDistance {
    /// The check: `isnotnull(distance)` over `schema`.
    pub check: Arc<dyn Predicate>,
    /// The probe input's columns the distance reads, in `schema` order.
    pub left_columns: Vec<usize>,
    /// The build input's columns the distance reads, after the probe's in `schema`.
    pub right_columns: Vec<usize>,
    /// The narrow batch's schema.
    pub schema: SchemaRef,
}

/// An as-of merge's encoders.
pub(crate) struct AsOfMerge {
    pub(crate) left_column: usize,
    pub(crate) right_column: usize,
    /// The columns the inputs sort by (the as-of columns unless [`AsOfMergeSpec::sort`]).
    pub(crate) sort_columns: (usize, usize),
    /// The as-of columns are not in sort order: each left row reads its group from the first row
    /// ([`Merge::as_of_scan`]).
    scan: bool,
    left: Arc<KeyEncoder>,
    right: Arc<KeyEncoder>,
    backward: bool,
    allow_exact: bool,
    /// Spark's distance check, compiled ([`AsOfMergeSpec::distance`]).
    distance: Option<AsOfDistance>,
    /// The distance counts on every passing pair ([`AsOfMergeSpec::distance_on_every_pair`]).
    every_pair: bool,
    /// The as-of values' ANSI casts, out of sort order ([`AsOfMergeSpec::left_cast`]).
    left_cast: Option<AsOfDistance>,
    /// [`AsOfMergeSpec::right_cast`].
    right_cast: Option<AsOfDistance>,
    /// [`AsOfMergeSpec::local_zone`] of the SQL form, resolved.
    descent: Option<ZoneRef>,
    /// [`AsOfMergeSpec::local_zone`] of the Connect form, resolved: its matches are checked
    /// ([`AsOfMerge::turns_back`]).
    zone_check: Option<ZoneRef>,
    /// [`AsOfChecks::residual_raises`].
    residual_raises: bool,
}

/// Whether sort rows of `a` and `b` compare as one type: equal but for nested field names and
/// nullability, which the row format does not encode. Spark's `(l.ts, l.seq) >= (r.ts, r.seq)`
/// compares structs whose field names are each side's column names.
fn same_layout(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::Struct(x), DataType::Struct(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y.iter())
                    .all(|(p, q)| same_layout(p.data_type(), q.data_type()))
        }
        (DataType::List(x), DataType::List(y))
        | (DataType::LargeList(x), DataType::LargeList(y)) => {
            same_layout(x.data_type(), y.data_type())
        }
        (DataType::FixedSizeList(x, n), DataType::FixedSizeList(y, m)) => {
            n == m && same_layout(x.data_type(), y.data_type())
        }
        _ => a == b,
    }
}

impl AsOfMerge {
    pub(crate) fn new(
        left: &Schema,
        right: &Schema,
        spec: &AsOfMergeSpec,
        checks: AsOfChecks,
    ) -> Result<Self> {
        let AsOfChecks {
            distance,
            left_cast,
            right_cast,
            residual_raises,
        } = checks;
        let types = (
            left.fields().get(spec.left_column).map(|f| f.data_type()),
            right.fields().get(spec.right_column).map(|f| f.data_type()),
        );
        match types {
            (Some(a), Some(b)) if same_layout(a, b) => {}
            _ => {
                return Err(internal(
                    "an as-of join's columns are missing or of two types".to_owned(),
                ));
            }
        }
        let scan = spec.sort.is_some_and(|s| !s.monotone);
        if (left_cast.is_some() || right_cast.is_some()) && !scan {
            return Err(internal(
                "an as-of join's casts are checked only out of its sort order".to_owned(),
            ));
        }
        if scan && (spec.direction != AsOfMergeDirection::Backward || spec.distance_on_every_pair) {
            return Err(internal(
                "an as-of join out of its sort order other than a SQL backward one".to_owned(),
            ));
        }
        let sort_columns = spec
            .sort
            .map_or((spec.left_column, spec.right_column), |s| (s.left, s.right));
        if sort_columns.0 >= left.fields().len() || sort_columns.1 >= right.fields().len() {
            return Err(internal(
                "an as-of join's sort columns are missing".to_owned(),
            ));
        }
        let (descent, zone_check) = match &spec.local_zone {
            None => (None, None),
            Some(zone) => {
                let micros = matches!(
                    right.fields().get(spec.right_column).map(|f| f.data_type()),
                    Some(DataType::Timestamp(TimeUnit::Microsecond, Some(_)))
                );
                if scan || !micros {
                    return Err(internal(
                        "an as-of join's local times are only for TIMESTAMP values in sort order"
                            .to_owned(),
                    ));
                }
                if spec.distance_on_every_pair {
                    (None, Some(resolve_zone(zone)?))
                } else if spec.direction == AsOfMergeDirection::Forward {
                    (Some(resolve_zone(zone)?), None)
                } else {
                    return Err(internal(
                        "an as-of join's local-time descent is only for a SQL forward one"
                            .to_owned(),
                    ));
                }
            }
        };
        Ok(Self {
            left_column: spec.left_column,
            right_column: spec.right_column,
            sort_columns,
            scan,
            left: KeyEncoder::new(left, &[SortKey::asc(spec.left_column)])?,
            right: KeyEncoder::new(right, &[SortKey::asc(spec.right_column)])?,
            backward: spec.direction == AsOfMergeDirection::Backward,
            allow_exact: spec.allow_exact,
            // Spark's SQL scan evaluates no distance backward.
            distance: (spec.direction == AsOfMergeDirection::Forward
                || spec.distance_on_every_pair)
                .then_some(distance)
                .flatten(),
            every_pair: spec.distance_on_every_pair,
            left_cast,
            right_cast,
            descent,
            zone_check,
            residual_raises,
        })
    }

    /// Whether Spark's `min_by` could take another right row than `pick` for its left row: an
    /// instant beyond a DST fallback whose local date-time is as near
    /// ([`AsOfMergeSpec::local_zone`], Connect form): backward an earlier one reading no earlier,
    /// forward a later one reading no later. Equal local distances tie, and `min_by` keeps either.
    fn turns_back(&self, pick: &Pick) -> bool {
        let Some(zone) = &self.zone_check else {
            return false;
        };
        let column = pick.batch.data().column(self.right_column);
        // `new` refuses other types; a value it cannot read is checked as unsafe.
        column
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .filter(|values| values.is_valid(pick.row))
            .is_none_or(|values| {
                zone.local_time_turns_back_near(values.value(pick.row), !self.backward)
            })
    }

    /// Right row `row`'s local date-time in the descent's zone, as microseconds (Spark's
    /// `subtractTimestamps` reads both operands this way). `None` for a NULL value.
    fn local_micros(&self, zone: &ZoneRef, batch: &Batch, row: usize) -> Result<Option<i64>> {
        let column = batch.data().column(self.right_column);
        let Some(values) = column.as_any().downcast_ref::<TimestampMicrosecondArray>() else {
            return Err(internal(
                "an as-of join's local-time descent over a column that is not TIMESTAMP".to_owned(),
            ));
        };
        if values.is_null(row) {
            return Ok(None);
        }
        let utc = values.value(row);
        let offset = i64::from(zone.offset_at_utc(utc.div_euclid(1_000_000)));
        Ok(Some(utc.saturating_add(offset.saturating_mul(1_000_000))))
    }

    /// Whether right value `r` may match left value `l`.
    fn passes(&self, r: &[u8], l: &[u8]) -> bool {
        match (self.backward, self.allow_exact) {
            (true, true) => r <= l,
            (true, false) => r < l,
            (false, true) => r >= l,
            (false, false) => r > l,
        }
    }
}

/// A right row: its batch, the batch's serial and the row.
#[derive(Clone)]
struct Pick {
    batch: Arc<Batch>,
    serial: u64,
    row: usize,
}

/// Where an as-of join without a residual is in the current group. It is kept across the left
/// batches of the group's key (their values only grow), so the group is read once however many
/// left batches the key spans.
#[derive(Default)]
pub(crate) struct AsOfCursor {
    /// The last right row that passed a left row (backward).
    candidate: Option<Pick>,
    /// The current chunk's as-of values, from its first row, by the chunk's serial.
    chunk_values: Option<(u64, Rows)>,
    /// Every right row of the group was read.
    exhausted: bool,
    /// Forward with a distance (SQL form): the one left row whose next passing right row is still
    /// to come (Spark evaluates the distance there before it stops). One at most: only the first
    /// row of a run matched at one right row waits, so one left batch at most is kept.
    awaiting: Option<Awaiting>,
    /// Pairs (left batch, left row, right row) whose distance is to be evaluated.
    checks: Vec<(Arc<Keyed>, usize, Pick)>,
    /// Every-pair distance without a residual: the left row of the key's farthest passing pair
    /// (backward the last matched left row, forward the first).
    extreme_left: Option<(Arc<Keyed>, usize)>,
    /// Its right row: backward the first right row that passed a left row, forward the group's
    /// last right row with a value (read to the group's end at the key's end).
    extreme_right: Option<Pick>,
    /// Comparisons (and weighted residual pairs) of the out-of-order scan since this driver last
    /// yielded: a slice is decided only at its end, so its steps make no output that would end the
    /// driver's turn ([`SCAN_STEP_COMPARISONS`]).
    work: usize,
    /// Forward with a local-time descent, without a residual ([`AsOfMergeSpec::local_zone`]):
    /// the run of right rows from the last left row's first passing row.
    descent: Option<Descent>,
    /// The last right row checked for a DST fallback ([`AsOfMerge::turns_back`]), as (chunk
    /// serial, row): a run of left rows matched at one right row checks it once.
    zone_checked: Option<(u64, usize)>,
    /// A match Spark could have made at another row was emitted: the step raises.
    turned_back: bool,
}

/// A forward descent ([`AsOfMergeSpec::local_zone`]): from the right row a left row first passed,
/// the right rows whose local times strictly descend. Every left row whose first passing row is
/// in the run takes its last row (the run from there is the same), so a left row takes it when it
/// passes that row's value; the run is decided at the first right row whose local time is not
/// smaller, or at the group's end.
struct Descent {
    /// The run's last row so far.
    best: Pick,
    /// Its local date-time.
    best_local: i64,
    /// Its as-of value, encoded.
    best_value: Vec<u8>,
    /// The run is decided.
    resolved: bool,
    /// With a distance: the left row that started the run (its `R - L` is the largest of the
    /// left rows the run serves), checked on every row the scan reads for it.
    first: Option<(Arc<Keyed>, usize)>,
}

/// A left row matched at a right row, waiting for the next right row with a value.
struct Awaiting {
    left: Arc<Keyed>,
    row: usize,
    /// The right row it matched, as (chunk serial, row).
    at: (u64, usize),
}

impl AsOfCursor {
    /// The waiting row's check against `pick`, when `pick` is not the row it matched.
    fn take_awaiting(&mut self, pick: &Pick) {
        if self
            .awaiting
            .as_ref()
            .is_some_and(|w| w.at != (pick.serial, pick.row))
            && let Some(w) = self.awaiting.take()
        {
            self.checks.push((w.left, w.row, pick.clone()));
        }
    }
}

/// A forward left row's state in [`Merge::as_of_filtered`]: no passing pair yet.
const OPEN: u8 = 0;
/// Matched (or started, with a descent), its next passing pair to come.
const WAITING: u8 = 1;
/// Decided.
const DONE: u8 = 2;

/// Left rows `start..end` of the current left batch being matched.
pub(crate) struct AsOfSlice {
    start: usize,
    end: usize,
    /// The first left row without its match: the rows before it are emitted (without a residual,
    /// and backward with one).
    next: usize,
    /// The left rows' as-of values, from `start`.
    values: Rows,
    /// Backward with a residual (and forward with one and a descent): per left row from `start`,
    /// its best match so far.
    best: Vec<Option<Pick>>,
    /// Forward with a residual and a descent: per left row from `start`, its best match's local
    /// date-time.
    best_local: Vec<i64>,
    /// Forward with a residual: the left rows still without a match, ascending.
    open: Vec<usize>,
    /// Forward with a residual: the left rows before it have a value the right rows read reach.
    reached: usize,
    /// Forward with a residual and a distance: matched left rows whose next passing pair is to
    /// come.
    awaiting: Vec<usize>,
    /// The bytes reserved for the copied best rows (backward with a residual).
    held: usize,
    /// Out of sort order ([`Merge::as_of_scan`]): the left rows not yet decided, from `start`, in no
    /// order (a decided row is swapped out).
    undecided: Vec<usize>,
    /// Out of sort order: a left row from `start` whose value's cast failed (try mode) and whose
    /// sort value is not NULL: Spark's comparison raises at its first right row.
    failed: Option<usize>,
}

/// Left-right comparisons one step of an out-of-order scan makes before it yields
/// ([`Merge::as_of_scan`]): a chunk of thousands of right rows against thousands of open left
/// rows is millions of comparisons, longer than a driver may run without yielding.
const SCAN_STEP_COMPARISONS: usize = 1 << 18;

/// A residual pair's weight against [`SCAN_STEP_COMPARISONS`]: it is gathered and evaluated.
const PAIR_WORK: usize = 64;

impl Merge {
    /// The slice of left rows `start..end` of the current batch, its as-of values encoded. Its
    /// rows with a NULL value (they sort first) are unmatched at once.
    pub(super) fn as_of_slice(
        &mut self,
        a: &AsOfMerge,
        start: usize,
        end: usize,
    ) -> Result<AsOfSlice> {
        let l = self
            .left
            .current
            .clone()
            .ok_or_else(|| internal("an as-of slice without a left batch".to_owned()))?;
        let values = a.left.encode(&l.batch.data().slice(start, end - start))?;
        let nulls = l.batch.data().column(a.left_column).logical_nulls();
        let null = |i: usize| nulls.as_ref().is_some_and(|n| n.is_null(i));
        let mut next = start;
        // Out of sort order a NULL value may be anywhere: it is decided (unmatched) at once and
        // emitted in its place with the others. A NULL that a failed cast left (its sort value is
        // not NULL) stays open: it raises when it meets a right row.
        let mut failed = None;
        let undecided: Vec<usize> = if a.scan {
            let sort_nulls = a
                .left_cast
                .as_ref()
                .map(|_| l.batch.data().column(a.sort_columns.0).logical_nulls());
            let cast_failed = |i: usize| {
                sort_nulls
                    .as_ref()
                    .is_some_and(|n| !n.as_ref().is_some_and(|n| n.is_null(i)))
            };
            let mut open = Vec::with_capacity(end - start);
            for i in start..end {
                if !null(i) {
                    open.push(i - start);
                } else if failed.is_none() && cast_failed(i) {
                    failed = Some(i - start);
                }
            }
            open
        } else {
            while next < end && null(next) {
                self.as_of_emit(next, None);
                next += 1;
            }
            Vec::new()
        };
        let filtered = self.shared.filter.is_some();
        if filtered || a.scan {
            // With a residual (or out of sort order) each slice reads the group from its first
            // row, as the plain merge's residual pairs do: a slice's rows may need right rows the
            // last one passed.
            self.end_chunks();
            self.as_of_cursor.exhausted = false;
        }
        Ok(AsOfSlice {
            start,
            end,
            next,
            values,
            best: if (filtered && (a.backward || a.descent.is_some())) || a.scan {
                vec![None; end - start]
            } else {
                Vec::new()
            },
            best_local: if filtered && a.descent.is_some() {
                vec![i64::MAX; end - start]
            } else {
                Vec::new()
            },
            open: if filtered && !a.backward && !a.scan {
                (next..end).collect()
            } else {
                Vec::new()
            },
            reached: next,
            awaiting: Vec::new(),
            held: 0,
            undecided,
            failed,
        })
    }

    /// One step of a slice: the current chunk of the group, or the slice's end.
    pub(super) async fn as_of_step(&mut self, mut slice: AsOfSlice) -> Result<()> {
        self.query.check_cancelled()?;
        let Some(a) = self.as_of.clone() else {
            return Err(internal("an as-of step without its match".to_owned()));
        };
        let filtered = self.shared.filter.is_some();
        let decided = if a.scan {
            slice.undecided.is_empty() && slice.failed.is_none()
        } else if filtered && !a.backward {
            slice.open.is_empty() && slice.awaiting.is_empty()
        } else {
            slice.next >= slice.end
        };
        if decided {
            return self.as_of_end(&a, slice);
        }
        if self.as_of_cursor.exhausted || !self.next_chunk().await? {
            // No next right row: nothing left to check for the rows that wait for one.
            self.as_of_cursor.exhausted = true;
            self.as_of_cursor.awaiting = None;
            return self.as_of_end(&a, slice);
        }
        let Some(c) = self.chunks.current.clone() else {
            return self.as_of_end(&a, slice);
        };
        // The chunk's values, encoded once.
        let values = match self.as_of_cursor.chunk_values.take() {
            Some((serial, rows)) if serial == c.serial => rows,
            _ => a
                .right
                .encode(&c.batch.data().slice(c.start, c.end - c.start))?,
        };
        let mut work = 0;
        let visited = if a.scan {
            self.as_of_scan(&a, &mut slice, &c, &values)
                .map(|(visited, done)| {
                    work = done;
                    visited
                })
        } else if filtered {
            self.as_of_filtered(&a, &mut slice, &c, &values)
        } else if let Some(zone) = &a.descent {
            self.as_of_descend(&a, zone, &mut slice, &c, &values)
        } else {
            Ok(self.as_of_walk(&a, &mut slice, &c, &values))
        };
        self.as_of_cursor.chunk_values = Some((c.serial, values));
        let visited = visited?;
        self.as_of_turned_back()?;
        self.as_of_checks(&a)?;
        self.counters
            .as_of_right_rows
            .fetch_add(visited, Ordering::Relaxed);
        if ((filtered && (a.backward || a.descent.is_some())) || a.scan) && self.chunks.row >= c.end
        {
            self.as_of_compact(&mut slice, c.serial).await?;
            let mut held: Vec<u64> = slice.best[slice.next - slice.start..]
                .iter()
                .flatten()
                .map(|p| p.serial)
                .collect();
            held.sort_unstable();
            held.dedup();
            self.counters
                .as_of_held_chunks
                .fetch_max(held.len() as u64, Ordering::Relaxed);
        }
        self.phase = Phase::AsOf(slice);
        self.as_of_cursor.work = self.as_of_cursor.work.saturating_add(work);
        if self.as_of_cursor.work >= SCAN_STEP_COMPARISONS {
            self.as_of_cursor.work = 0;
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    /// Without a residual: the current chunk's rows against the slice's next left rows, from where
    /// the last slice of the key left the group. The right rows it moved past, as a count.
    fn as_of_walk(
        &mut self,
        a: &AsOfMerge,
        slice: &mut AsOfSlice,
        c: &Chunk,
        values: &Rows,
    ) -> u64 {
        let right_nulls = c.batch.data().column(a.right_column).logical_nulls();
        let mut visited = 0;
        while self.chunks.row < c.end && slice.next < slice.end {
            let r = self.chunks.row;
            if right_nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                self.chunks.row += 1;
                visited += 1;
                continue;
            }
            let pick = || Pick {
                batch: Arc::clone(&c.batch),
                serial: c.serial,
                row: r,
            };
            // The first right row after the waiting row's match passes it too (forward values
            // only grow): its distance is checked there.
            if self.as_of_cursor.awaiting.is_some() {
                self.as_of_cursor.take_awaiting(&pick());
            }
            if a.distance.is_some() && a.every_pair && !a.backward && r + 1 == c.end {
                // Forward's farthest right row so far: a chunk's last row has the largest value
                // of the chunk (NULLs sort first, so it has one when any row has).
                self.as_of_cursor.extreme_right = Some(pick());
            }
            let passes = a.passes(
                values.row(r - c.start).data(),
                slice.values.row(slice.next - slice.start).data(),
            );
            match (a.backward, passes) {
                // The best so far for the next left row and every later one (their values are
                // not smaller).
                (true, true) => {
                    if a.distance.is_some()
                        && a.every_pair
                        && self.as_of_cursor.extreme_right.is_none()
                    {
                        // The smallest right value any left row passes: the farthest.
                        self.as_of_cursor.extreme_right = Some(pick());
                    }
                    self.as_of_cursor.candidate = Some(pick());
                    self.chunks.row += 1;
                    visited += 1;
                }
                // This row and every later one is past the next left row: its match is decided.
                (true, false) => {
                    let candidate = self.as_of_cursor.candidate.clone();
                    self.as_of_emit(slice.next, candidate);
                    slice.next += 1;
                }
                // The first right row the next left row allows; it may serve the rows after it.
                (false, true) => {
                    self.as_of_emit(slice.next, Some(pick()));
                    // Only the first left row of a run matched at one right row waits: its
                    // value is the smallest, so its `R - L` is the largest of the run, here and
                    // at the next row; if it does not raise, none of the others does.
                    if a.distance.is_some()
                        && !a.every_pair
                        && self.as_of_cursor.awaiting.is_none()
                        && let Some(l) = self.left.current.clone()
                    {
                        self.as_of_cursor
                            .checks
                            .push((Arc::clone(&l), slice.next, pick()));
                        self.as_of_cursor.awaiting = Some(Awaiting {
                            left: l,
                            row: slice.next,
                            at: (c.serial, r),
                        });
                    }
                    slice.next += 1;
                }
                (false, false) => {
                    self.chunks.row += 1;
                    visited += 1;
                }
            }
        }
        visited
    }

    /// Forward with a local-time descent, without a residual ([`AsOfMergeSpec::local_zone`]):
    /// as [`Merge::as_of_walk`], but a left row's first passing right row starts a [`Descent`],
    /// read on while the next row's local time is strictly smaller; the left rows wait until it
    /// is decided, then each takes its last row if it passes that row's value. With a distance,
    /// the run's first left row checks every row the run reads, and the row that ends it, as
    /// Spark's scan evaluates `R - L` on each. The right rows it moved past, as a count.
    fn as_of_descend(
        &mut self,
        a: &AsOfMerge,
        zone: &ZoneRef,
        slice: &mut AsOfSlice,
        c: &Chunk,
        values: &Rows,
    ) -> Result<u64> {
        let right_nulls = c.batch.data().column(a.right_column).logical_nulls();
        let mut visited = 0;
        while slice.next < slice.end {
            let left = slice.values.row(slice.next - slice.start);
            // A decided run serves the next left rows that pass its last row.
            if let Some(d) = &self.as_of_cursor.descent
                && d.resolved
            {
                if a.passes(&d.best_value, left.data()) {
                    let best = d.best.clone();
                    self.as_of_emit(slice.next, Some(best));
                    slice.next += 1;
                    continue;
                }
                self.as_of_cursor.descent = None;
            }
            if self.chunks.row >= c.end {
                break;
            }
            let r = self.chunks.row;
            if right_nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                self.chunks.row += 1;
                visited += 1;
                continue;
            }
            let pick = Pick {
                batch: Arc::clone(&c.batch),
                serial: c.serial,
                row: r,
            };
            let value = values.row(r - c.start);
            match &mut self.as_of_cursor.descent {
                // The run goes on while the next row is strictly nearer.
                Some(d) => {
                    let local = a.local_micros(zone, &c.batch, r)?.unwrap_or(i64::MAX);
                    if let Some((l, i)) = &d.first {
                        self.as_of_cursor
                            .checks
                            .push((Arc::clone(l), *i, pick.clone()));
                    }
                    if local < d.best_local {
                        d.best = pick;
                        d.best_local = local;
                        d.best_value = value.data().to_vec();
                        self.chunks.row += 1;
                        visited += 1;
                    } else {
                        d.resolved = true;
                    }
                }
                None if a.passes(value.data(), left.data()) => {
                    let first = match (&a.distance, &self.left.current) {
                        (Some(_), Some(l)) => Some((Arc::clone(l), slice.next)),
                        _ => None,
                    };
                    if let Some((l, i)) = &first {
                        self.as_of_cursor
                            .checks
                            .push((Arc::clone(l), *i, pick.clone()));
                    }
                    self.as_of_cursor.descent = Some(Descent {
                        best_local: a.local_micros(zone, &c.batch, r)?.unwrap_or(i64::MAX),
                        best_value: value.data().to_vec(),
                        best: pick,
                        resolved: false,
                        first,
                    });
                    self.chunks.row += 1;
                    visited += 1;
                }
                None => {
                    self.chunks.row += 1;
                    visited += 1;
                }
            }
        }
        Ok(visited)
    }

    /// With a residual: the pairs of the current chunk's rows that the comparison allows, up to
    /// [`PAIR_BATCH`] at once, through the residual. Forward emits a left row at its first passing
    /// pair; backward keeps each open row's last passing pair and emits the row at the first right
    /// row past its value. Backward thus evaluates every pair the comparison allows (Spark scans
    /// from the left row's position until the residual passes); a row already emitted is not
    /// paired again. The right rows it moved past, as a count.
    fn as_of_filtered(
        &mut self,
        a: &AsOfMerge,
        slice: &mut AsOfSlice,
        c: &Chunk,
        values: &Rows,
    ) -> Result<u64> {
        let (Some(l), Some(filter)) = (self.left.current.clone(), self.shared.filter.clone())
        else {
            return Ok(0);
        };
        let right_nulls = c.batch.data().column(a.right_column).logical_nulls();
        let left_value = |i: usize| slice.values.row(i - slice.start);
        let mut visited = 0;
        // (left row, chunk row), in right-row order.
        let mut pairs: Vec<(usize, usize)> = Vec::new();
        while self.chunks.row < c.end {
            let r = self.chunks.row;
            if right_nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                self.chunks.row += 1;
                visited += 1;
                continue;
            }
            let rv = values.row(r - c.start);
            let open: &[usize] = if a.backward {
                if slice.next < slice.end && !a.passes(rv.data(), left_value(slice.next).data()) {
                    if !pairs.is_empty() {
                        // The pairs gathered so far may still change its best row.
                        break;
                    }
                    let best = slice.best[slice.next - slice.start].take();
                    self.as_of_emit(slice.next, best);
                    slice.next += 1;
                    continue;
                }
                if slice.next >= slice.end {
                    break;
                }
                &[]
            } else {
                while slice.reached < slice.end
                    && a.passes(rv.data(), left_value(slice.reached).data())
                {
                    slice.reached += 1;
                }
                let k = slice.open.partition_point(|&i| i < slice.reached);
                &slice.open[..k]
            };
            let n = if a.backward {
                slice.end - slice.next
            } else {
                open.len() + slice.awaiting.len()
            };
            if n > 0 && !pairs.is_empty() && pairs.len() + n > PAIR_BATCH {
                break;
            }
            if a.backward {
                pairs.extend((slice.next..slice.end).map(|i| (i, r)));
            } else {
                pairs.extend(open.iter().map(|&i| (i, r)));
                pairs.extend(slice.awaiting.iter().map(|&i| (i, r)));
            }
            self.chunks.row += 1;
            visited += 1;
            if pairs.len() >= PAIR_BATCH {
                break;
            }
        }
        if pairs.is_empty() {
            return Ok(visited);
        }
        let mask = self.as_of_pairs(&l, c, &filter, &pairs);
        let pick = |r: usize| Pick {
            batch: Arc::clone(&c.batch),
            serial: c.serial,
            row: r,
        };
        if a.backward {
            let mask = mask?;
            let every = a.every_pair && a.distance.is_some();
            // Rows come in as-of order: the last passing pair is the nearest. Every passing
            // pair's distance counts on the Connect form.
            for (j, &(i, r)) in pairs.iter().enumerate() {
                if mask.is_valid(j) && mask.value(j) {
                    if every {
                        self.as_of_cursor.checks.push((Arc::clone(&l), i, pick(r)));
                    }
                    slice.best[i - slice.start] = Some(pick(r));
                }
            }
            return Ok(visited);
        }
        // One state per slice row (pairs come only from open and waiting rows).
        let mut state = vec![OPEN; slice.end - slice.start];
        for &w in &slice.awaiting {
            state[w - slice.start] = WAITING;
        }
        let mut matched: Vec<usize> = Vec::new();
        // With a descent, each pair's right local date-time.
        let locals: Vec<i64> = match a.descent.as_ref() {
            Some(zone) => pairs
                .iter()
                .map(|&(_, r)| {
                    a.local_micros(zone, &c.batch, r)
                        .map(|v| v.unwrap_or(i64::MAX))
                })
                .collect::<Result<_>>()?,
            None => Vec::new(),
        };
        let (start, width) = (slice.start, slice.end - slice.start);
        let mut pass = |merge: &mut Self, state: &mut [u8], j: usize| {
            let (i, r) = pairs[j];
            let local = locals.get(j).copied().unwrap_or(i64::MAX);
            merge.as_of_forward_pass(a, slice, &l, state, &mut matched, i, pick(r), local);
        };
        match mask {
            Ok(mask) => {
                for j in 0..pairs.len() {
                    if mask.is_valid(j) && mask.value(j) {
                        pass(self, &mut state, j);
                    }
                }
            }
            // The batch evaluated the residual past where Spark's scan stops for some rows: in
            // rounds, each of only every live row's next pair, the pairs Spark's scan reaches.
            // An error of a round is Spark's too (SQL form; the Connect form's join evaluates
            // every pair). Which error: the earliest round's, then the first in left-row order,
            // where Spark raises the first left row's in sort order. The two differ only for a
            // residual with two sub-expressions that raise different errors on different rows.
            Err(_) if !a.every_pair => {
                let mut queue: Vec<Vec<usize>> = vec![Vec::new(); width];
                for (j, &(i, _)) in pairs.iter().enumerate() {
                    queue[i - start].push(j);
                }
                let mut next = vec![0usize; width];
                // The rows still taking pairs: a round costs its live rows, not the slice.
                let mut live: Vec<usize> = (0..width).filter(|&at| !queue[at].is_empty()).collect();
                loop {
                    live.retain(|&at| state[at] != DONE && next[at] < queue[at].len());
                    if live.is_empty() {
                        break;
                    }
                    let round: Vec<usize> = live
                        .iter()
                        .map(|&at| {
                            let j = queue[at][next[at]];
                            next[at] += 1;
                            j
                        })
                        .collect();
                    let some: Vec<(usize, usize)> = round.iter().map(|&j| pairs[j]).collect();
                    let mask = self.as_of_pairs(&l, c, &filter, &some)?;
                    for (k, &j) in round.iter().enumerate() {
                        if mask.is_valid(k) && mask.value(k) {
                            pass(self, &mut state, j);
                        }
                    }
                }
            }
            Err(e) => return Err(e),
        }
        slice.awaiting = (slice.start..slice.end)
            .filter(|&i| state[i - slice.start] == WAITING)
            .collect();
        matched.sort_unstable();
        slice.open.retain(|i| matched.binary_search(i).is_err());
        Ok(visited)
    }

    /// The residual over `pairs` (left row of `l`, row of chunk `c`), one value per pair.
    fn as_of_pairs(
        &self,
        l: &Keyed,
        c: &Chunk,
        filter: &Arc<dyn crate::Predicate>,
        pairs: &[(usize, usize)],
    ) -> Result<arrow_array::BooleanArray> {
        let left_idx: Vec<(usize, usize)> = pairs.iter().map(|&(i, _)| (0, i)).collect();
        let right_idx: Vec<(usize, usize)> = pairs.iter().map(|&(_, r)| (0, r)).collect();
        let mut columns = gather(
            std::slice::from_ref(l.batch.data()),
            &left_idx,
            self.left_columns,
        )?;
        columns.extend(gather(
            std::slice::from_ref(c.batch.data()),
            &right_idx,
            self.right_columns,
        )?);
        let candidates = super::record(&self.shared.filter_schema, columns, pairs.len())?;
        let mask = filter.evaluate_in(&candidates, self.partition)?;
        if mask.len() != pairs.len() {
            return Err(internal(
                "a join filter returned the wrong row count".to_owned(),
            ));
        }
        Ok(mask)
    }

    /// Forward with a residual: left row `i` passes the residual with right row `p` (local
    /// date-time `local` with a descent). A row's first passing pair is its match. With a
    /// distance its next passing pair is checked too, then the row is done; on the Connect form
    /// every later passing pair is, so the row waits to the group's end. A residual that may raise
    /// also keeps a matched row waiting for its next passing pair, where Spark's scan stops. With
    /// a descent the first passing pair starts it: the row waits, takes each next passing pair
    /// whose local time is strictly smaller (checking each with a distance) and is emitted at the
    /// first that is not, or at the group's end.
    #[expect(
        clippy::too_many_arguments,
        reason = "one pair's step over the slice's per-row state"
    )]
    fn as_of_forward_pass(
        &mut self,
        a: &AsOfMerge,
        slice: &mut AsOfSlice,
        l: &Arc<Keyed>,
        state: &mut [u8],
        matched: &mut Vec<usize>,
        i: usize,
        p: Pick,
        local: i64,
    ) {
        let every = a.every_pair && a.distance.is_some();
        let at = i - slice.start;
        match state[at] {
            WAITING if a.descent.is_some() => {
                if a.distance.is_some() {
                    self.as_of_cursor.checks.push((Arc::clone(l), i, p.clone()));
                }
                if local < slice.best_local[at] {
                    slice.best[at] = Some(p);
                    slice.best_local[at] = local;
                } else {
                    let best = slice.best[at].take();
                    self.as_of_emit(i, best);
                    state[at] = DONE;
                }
            }
            WAITING => {
                if a.distance.is_some() {
                    self.as_of_cursor.checks.push((Arc::clone(l), i, p));
                }
                if !every {
                    state[at] = DONE;
                }
            }
            OPEN if a.descent.is_some() => {
                if a.distance.is_some() {
                    self.as_of_cursor.checks.push((Arc::clone(l), i, p.clone()));
                }
                slice.best[at] = Some(p);
                slice.best_local[at] = local;
                matched.push(i);
                state[at] = WAITING;
            }
            OPEN => {
                self.as_of_emit(i, Some(p.clone()));
                matched.push(i);
                if a.distance.is_some() {
                    self.as_of_cursor.checks.push((Arc::clone(l), i, p));
                }
                state[at] = if a.distance.is_some() || (a.residual_raises && !a.every_pair) {
                    WAITING
                } else {
                    DONE
                };
            }
            _ => {}
        }
    }

    /// Out of sort order (backward, Spark's `findBestBackward` per left row): each undecided left
    /// row against the current chunk's rows in group order. A right row it passes (and the residual
    /// keeps) is its best so far; the first right row it does not pass once it has a best decides
    /// it; a pass the residual drops neither sets a best nor decides. A NULL right value passes
    /// nothing. The residual is evaluated only on pairs Spark evaluates it on: the rows' passing
    /// pairs before their deciding row, about [`PAIR_BATCH`] at a time; a row whose decision waits
    /// on pairs not yet evaluated stops the chunk until they are. Each right row costs the open
    /// rows only. A value whose cast failed raises where Spark's comparison would: a left one at
    /// its first right row, a right one when the scan reaches it with a row open. The right rows
    /// it moved past and the work it did (comparisons, and [`PAIR_WORK`] per residual pair), as
    /// counts.
    fn as_of_scan(
        &mut self,
        a: &AsOfMerge,
        slice: &mut AsOfSlice,
        c: &Chunk,
        values: &Rows,
    ) -> Result<(u64, usize)> {
        let Some(l) = self.left.current.clone() else {
            return Ok((0, 0));
        };
        if self.chunks.row < c.end
            && let Some(k) = slice.failed.take()
        {
            // Spark evaluates the left operand first: its cast raises at the first right row.
            if let Some(check) = &a.left_cast {
                self.as_of_cast(check, l.batch.data(), slice.start + k, true)?;
            }
        }
        let filter = self.shared.filter.clone();
        let right_nulls = c.batch.data().column(a.right_column).logical_nulls();
        let right_sort_nulls = a
            .right_cast
            .as_ref()
            .map(|_| c.batch.data().column(a.sort_columns.1).logical_nulls());
        let pick = |r: usize| Pick {
            batch: Arc::clone(&c.batch),
            serial: c.serial,
            row: r,
        };
        let mut visited = 0;
        // (left row, chunk row), in right-row order; the rows with a pair among them (`pending`
        // marks them, `waiting` lists them). A row with a pending pair is never decided before
        // its pairs are evaluated (the `waits` break), so `waiting` rows stay open.
        let mut pairs: Vec<(usize, usize)> = Vec::new();
        let mut pending = vec![false; slice.end - slice.start];
        let mut waiting: Vec<usize> = Vec::new();
        // Comparisons this step made: each right row costs the open rows, so a step stops past
        // [`SCAN_STEP_COMPARISONS`] (after one row at least) and the next goes on from that row.
        let mut compared = 0;
        while self.chunks.row < c.end && !slice.undecided.is_empty() {
            if compared >= SCAN_STEP_COMPARISONS {
                break;
            }
            compared += slice.undecided.len();
            let r = self.chunks.row;
            let null = right_nulls.as_ref().is_some_and(|n| n.is_null(r));
            let cast_failed = null
                && right_sort_nulls
                    .as_ref()
                    .is_some_and(|n| !n.as_ref().is_some_and(|n| n.is_null(r)));
            let rv = (!null).then(|| values.row(r - c.start));
            let passes =
                |k: usize| rv.is_some_and(|v| a.passes(v.data(), slice.values.row(k).data()));
            if !pairs.is_empty() {
                // A row this right row would decide waits on its pairs' residual (and a right
                // value that raises waits for the rows it may not reach); the batch stays
                // bounded.
                let waits = cast_failed || waiting.iter().any(|&k| !passes(k));
                if waits || pairs.len() >= PAIR_BATCH {
                    break;
                }
            }
            if cast_failed && let Some(check) = &a.right_cast {
                // An open left row compares with this right row: Spark casts it there.
                self.as_of_cast(check, c.batch.data(), r, false)?;
            }
            let mut j = 0;
            while let Some(&k) = slice.undecided.get(j) {
                if passes(k) {
                    if filter.is_some() {
                        pairs.push((slice.start + k, r));
                        if !pending[k] {
                            pending[k] = true;
                            waiting.push(k);
                        }
                    } else {
                        slice.best[k] = Some(pick(r));
                    }
                    j += 1;
                } else if slice.best[k].is_some() {
                    slice.undecided.swap_remove(j);
                } else {
                    j += 1;
                }
            }
            self.chunks.row += 1;
            visited += 1;
        }
        let Some(filter) = filter.filter(|_| !pairs.is_empty()) else {
            return Ok((visited, compared));
        };
        let left_idx: Vec<(usize, usize)> = pairs.iter().map(|&(i, _)| (0, i)).collect();
        let right_idx: Vec<(usize, usize)> = pairs.iter().map(|&(_, r)| (0, r)).collect();
        let mut columns = gather(
            std::slice::from_ref(l.batch.data()),
            &left_idx,
            self.left_columns,
        )?;
        columns.extend(gather(
            std::slice::from_ref(c.batch.data()),
            &right_idx,
            self.right_columns,
        )?);
        let candidates = super::record(&self.shared.filter_schema, columns, pairs.len())?;
        let mask = filter.evaluate_in(&candidates, self.partition)?;
        if mask.len() != pairs.len() {
            return Err(internal(
                "a join filter returned the wrong row count".to_owned(),
            ));
        }
        // In right-row order: a row's last kept pair is its best.
        for (j, &(i, r)) in pairs.iter().enumerate() {
            if mask.is_valid(j) && mask.value(j) {
                slice.best[i - slice.start] = Some(pick(r));
            }
        }
        Ok((
            visited,
            compared.saturating_add(pairs.len().saturating_mul(PAIR_WORK)),
        ))
    }

    /// The key's left rows are done: the rows still waiting for their next passing right row
    /// (forward, without a residual) get it now, read on from where the walk stopped.
    pub(super) async fn as_of_finish(&mut self) -> Result<()> {
        let Some(a) = self.as_of.clone() else {
            return Ok(());
        };
        // Forward on the Connect form: the farthest right row is the group's last one with a
        // value, so the group is read to its end (Spark's `min_by` reads every row too).
        let to_end = a.every_pair
            && a.distance.is_some()
            && !a.backward
            && self.shared.filter.is_none()
            && self.as_of_cursor.extreme_left.is_some();
        let mut visited = 0;
        while (to_end || self.as_of_cursor.awaiting.is_some()) && !self.as_of_cursor.exhausted {
            self.query.check_cancelled()?;
            if !self.next_chunk().await? {
                self.as_of_cursor.exhausted = true;
                break;
            }
            let Some(c) = self.chunks.current.clone() else {
                break;
            };
            let nulls = c.batch.data().column(a.right_column).logical_nulls();
            while self.chunks.row < c.end {
                let r = self.chunks.row;
                if !nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                    let pick = Pick {
                        batch: Arc::clone(&c.batch),
                        serial: c.serial,
                        row: r,
                    };
                    self.as_of_cursor.take_awaiting(&pick);
                    if to_end {
                        if r + 1 == c.end {
                            self.as_of_cursor.extreme_right = Some(pick);
                        }
                    } else if self.as_of_cursor.awaiting.is_none() {
                        break;
                    }
                }
                self.chunks.row += 1;
                visited += 1;
            }
            // The checks gathered here pin their chunks: evaluate them before the next one.
            self.as_of_checks(&a)?;
        }
        self.counters
            .as_of_right_rows
            .fetch_add(visited, Ordering::Relaxed);
        self.as_of_cursor.awaiting = None;
        if let (Some((left, i)), Some(right)) = (
            self.as_of_cursor.extreme_left.take(),
            self.as_of_cursor.extreme_right.take(),
        ) {
            self.as_of_cursor.checks.push((left, i, right));
        }
        self.as_of_checks(&a)
    }

    /// Evaluates Spark's distance on the pairs gathered for it; only what it raises matters.
    fn as_of_checks(&mut self, a: &AsOfMerge) -> Result<()> {
        let checks = std::mem::take(&mut self.as_of_cursor.checks);
        let Some(distance) = &a.distance else {
            return Ok(());
        };
        if checks.is_empty() {
            return Ok(());
        }
        let mut lefts: Vec<(u64, RecordBatch)> = Vec::new();
        let mut rights: Vec<(u64, RecordBatch)> = Vec::new();
        let source = |sources: &mut Vec<(u64, RecordBatch)>, serial: u64, b: &Batch| match sources
            .iter()
            .position(|(s, _)| *s == serial)
        {
            Some(at) => at,
            None => {
                sources.push((serial, b.data().clone()));
                sources.len() - 1
            }
        };
        let mut left_idx = Vec::with_capacity(checks.len());
        let mut right_idx = Vec::with_capacity(checks.len());
        for (l, i, p) in &checks {
            left_idx.push((source(&mut lefts, l.serial, &l.batch), *i));
            right_idx.push((source(&mut rights, p.serial, &p.batch), p.row));
        }
        let lefts: Vec<RecordBatch> = lefts.into_iter().map(|(_, b)| b).collect();
        let rights: Vec<RecordBatch> = rights.into_iter().map(|(_, b)| b).collect();
        // Only the columns the distance reads (its two values, usually).
        let take = |sources: &[RecordBatch], idx: &[(usize, usize)], cols: &[usize]| {
            cols.iter()
                .map(|&c| {
                    let arrays: Vec<&dyn Array> =
                        sources.iter().map(|b| b.column(c).as_ref()).collect();
                    arrow_select::interleave::interleave(&arrays, idx)
                        .map_err(|e| internal(e.to_string()))
                })
                .collect::<Result<Vec<_>>>()
        };
        let mut columns = take(&lefts, &left_idx, &distance.left_columns)?;
        columns.extend(take(&rights, &right_idx, &distance.right_columns)?);
        let pairs = super::record(&distance.schema, columns, checks.len())?;
        distance.check.evaluate_in(&pairs, self.partition)?;
        Ok(())
    }

    /// Raises the error of an as-of value's ANSI cast on `row` of `batch` (the left input's when
    /// `left`), which its try-mode value showed failed. A cast that does not raise leaves the
    /// value NULL, which matches nothing.
    fn as_of_cast(
        &self,
        check: &AsOfDistance,
        batch: &RecordBatch,
        row: usize,
        left: bool,
    ) -> Result<()> {
        let one = batch.slice(row, 1);
        let columns = if left {
            &check.left_columns
        } else {
            &check.right_columns
        };
        let columns = columns.iter().map(|&c| Arc::clone(one.column(c))).collect();
        let pair = super::record(&check.schema, columns, 1)?;
        check.check.evaluate_in(&pair, self.partition)?;
        Ok(())
    }

    /// Backward with a residual, once a chunk is read: the open rows' best rows are copied into one
    /// compact batch, its bytes reserved, so the slice keeps no read chunk alive (a spilled group
    /// would otherwise come back into memory, unreserved, a chunk per open row). Each distinct right
    /// row is copied once, however many open rows picked it, and the copy's estimated bytes are
    /// reserved before it is made. The estimate is each source batch's average bytes per row, so a
    /// picked row much larger than its batch's average (one 64 KiB row among small ones) is copied
    /// before its excess is reserved, by the true-up after the copy; that excess is bounded by one
    /// source batch, which the read chunk already reserves.
    async fn as_of_compact(&mut self, slice: &mut AsOfSlice, serial: u64) -> Result<()> {
        let from = slice.next - slice.start;
        if !slice.best[from..]
            .iter()
            .any(|p| p.as_ref().is_some_and(|p| p.serial == serial))
        {
            return Ok(());
        }
        // Per source batch: its serial, data and rows taken; the distinct rows to copy, as
        // (source, row); per open row with a pick, (slice row, row of the copy).
        let mut sources: Vec<(u64, RecordBatch, usize)> = Vec::new();
        let mut idx: Vec<(usize, usize)> = Vec::new();
        let mut copied: HashMap<(u64, usize), usize> = HashMap::new();
        let mut at: Vec<(usize, usize)> = Vec::new();
        for (k, p) in slice.best.iter().enumerate().skip(from) {
            let Some(p) = p else { continue };
            let row = match copied.entry((p.serial, p.row)) {
                Entry::Occupied(e) => *e.get(),
                Entry::Vacant(e) => {
                    let s = match sources.iter().position(|(s, _, _)| *s == p.serial) {
                        Some(s) => s,
                        None => {
                            sources.push((p.serial, p.batch.data().clone(), 0));
                            sources.len() - 1
                        }
                    };
                    sources[s].2 += 1;
                    idx.push((s, p.row));
                    *e.insert(idx.len() - 1)
                }
            };
            at.push((k, row));
        }
        // The copy's bytes before it is made: each source's share of its batch by rows taken.
        let estimate: usize = sources
            .iter()
            .map(|(_, b, taken)| {
                let rows = b.num_rows().max(1);
                b.get_array_memory_size()
                    .saturating_mul(*taken)
                    .div_ceil(rows)
            })
            .sum();
        // A refused `grow` returns before anything changed: the picks still hold the old batches,
        // whose bytes `slice.held` still reserves.
        self.memory
            .grow(estimate)
            .await
            .map_err(KrishivError::from)?;
        let batches: Vec<RecordBatch> = sources.into_iter().map(|(_, b, _)| b).collect();
        let copy = match batches.first() {
            None => Ok(None),
            Some(first) => {
                let schema = first.schema();
                gather(&batches, &idx, schema.fields().len())
                    .and_then(|columns| super::record(&schema, columns, idx.len()))
                    .map(Some)
            }
        };
        let copy = match copy {
            Ok(Some(copy)) => copy,
            other => {
                self.memory.shrink(estimate);
                return other.map(|_| ());
            }
        };
        let bytes = copy.get_array_memory_size();
        if bytes > estimate {
            if let Err(e) = self.memory.grow(bytes - estimate).await {
                self.memory.shrink(estimate);
                return Err(KrishivError::from(e));
            }
        } else {
            self.memory.shrink(estimate - bytes);
        }
        // The copy is reserved: the old batches' reservation goes.
        self.memory.shrink(slice.held);
        slice.held = bytes;
        self.right.serial += 1;
        let batch = Arc::new(Batch::new(copy));
        for (k, row) in at {
            slice.best[k] = Some(Pick {
                batch: Arc::clone(&batch),
                serial: self.right.serial,
                row,
            });
        }
        Ok(())
    }

    /// The slice is decided, or the group is read: the left rows still open get their best row
    /// (backward) or none, and on to the next left rows.
    fn as_of_end(&mut self, a: &AsOfMerge, mut slice: AsOfSlice) -> Result<()> {
        let filtered = self.shared.filter.is_some();
        if filtered && !a.backward && !a.scan {
            for i in std::mem::take(&mut slice.open) {
                self.as_of_emit(i, None);
            }
            // A descent's rows still waiting: the group ended, their runs are decided.
            if a.descent.is_some() {
                for i in std::mem::take(&mut slice.awaiting) {
                    let best = slice.best[i - slice.start].take();
                    self.as_of_emit(i, best);
                }
            }
        } else {
            // A descent the group's end decided serves the left rows that pass its last row.
            let descent = if a.backward || filtered || a.scan {
                None
            } else {
                self.as_of_cursor
                    .descent
                    .as_ref()
                    .map(|d| (d.best.clone(), d.best_value.clone()))
            };
            for i in slice.next..slice.end {
                let pick = match (filtered || a.scan, a.backward) {
                    (true, _) => slice.best[i - slice.start].take(),
                    (false, true) => self.as_of_cursor.candidate.clone(),
                    (false, false) => descent.as_ref().and_then(|(best, value)| {
                        a.passes(value, slice.values.row(i - slice.start).data())
                            .then(|| best.clone())
                    }),
                };
                self.as_of_emit(i, pick);
            }
        }
        if slice.held > 0 {
            self.memory.shrink(slice.held);
        }
        self.left.pos = slice.end;
        if filtered || a.scan {
            self.end_chunks();
        }
        self.phase = Phase::NextSlice;
        self.as_of_turned_back()
    }

    /// Raises when a match was emitted that Spark could have made at another row across a DST
    /// fallback ([`AsOfMerge::turns_back`]).
    fn as_of_turned_back(&self) -> Result<()> {
        if self.as_of_cursor.turned_back {
            return Err(crate::join::unsupported(
                "a Connect as-of join on TIMESTAMP values whose match lies within a daylight \
                 saving fallback of the session time zone, where Spark measures the distance in \
                 local time (the same join away from a fallback, a fixed offset such as UTC, \
                 TIMESTAMP_NTZ values or the SQL form run)",
            ));
        }
        Ok(())
    }

    /// Left row `i` of the current batch with `pick`, or unmatched (a left join pads it).
    fn as_of_emit(&mut self, i: usize, pick: Option<Pick>) {
        let Some(l) = self.left.current.clone() else {
            return;
        };
        if let (Some(p), Some(a)) = (&pick, &self.as_of)
            && a.zone_check.is_some()
            && !self.as_of_cursor.turned_back
            && self.as_of_cursor.zone_checked != Some((p.serial, p.row))
        {
            self.as_of_cursor.zone_checked = Some((p.serial, p.row));
            self.as_of_cursor.turned_back = a.turns_back(p);
        }
        if pick.is_some()
            && self.shared.filter.is_none()
            && let Some(a) = &self.as_of
            && a.every_pair
            && a.distance.is_some()
            && (a.backward || self.as_of_cursor.extreme_left.is_none())
        {
            // The left row of the key's farthest passing pair: backward the largest matched
            // value (the last), forward the smallest (the first).
            self.as_of_cursor.extreme_left = Some((Arc::clone(&l), i));
        }
        match pick {
            Some(p) => {
                let left = self.out.left_source(&l.batch, l.serial);
                let right = self.out.right_source(&p.batch, p.serial);
                self.out.left_rows.push((left, i));
                self.out.right_rows.push((right, p.row));
            }
            None if self.shared.join_type.pads_probe() => {
                let left = self.out.left_source(&l.batch, l.serial);
                self.out.left_rows.push((left, i));
                self.out.right_rows.push((0, 0));
            }
            None => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Fields};

    use super::same_layout;

    fn row(a: &str, b: &str, nullable: bool) -> DataType {
        DataType::Struct(Fields::from(vec![
            Field::new(a, DataType::Int64, nullable),
            Field::new(b, DataType::Int32, false),
        ]))
    }

    #[test]
    fn values_of_one_layout_compare_whatever_their_field_names() {
        assert!(same_layout(
            &row("req_ts", "seq", false),
            &row("deploy_ts", "seq", true)
        ));
        let list = |f: DataType| DataType::List(Arc::new(Field::new("element", f, true)));
        assert!(same_layout(
            &list(row("a", "b", true)),
            &list(row("c", "d", false))
        ));
        assert!(!same_layout(&row("a", "b", true), &DataType::Int64));
        let wider = DataType::Struct(Fields::from(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, false),
        ]));
        assert!(!same_layout(&row("a", "b", true), &wider));
        assert!(!same_layout(&DataType::Int32, &DataType::Int64));
    }
}
