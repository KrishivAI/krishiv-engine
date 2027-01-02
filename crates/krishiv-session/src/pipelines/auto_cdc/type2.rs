// SPDX-License-Identifier: Apache-2.0
//! `AUTO CDC ... STORED AS SCD TYPE 2`: one microbatch of change rows applied to the history of each key.
//!
//! The target holds one row for each interval in which the tracked columns of a key did not change: `__START_AT`, and
//! `__END_AT`, which is null while the interval is open. The metadata column holds the sequence the row's values are
//! from. The auxiliary table has the target's columns and holds what the target does not show: deletes that closed no
//! interval (tombstones), and the older rows of a run of changes that the tracked columns do not tell apart. With
//! both, a change that comes late can be put in its place.
//!
//! A batch is applied in Spark's steps:
//!
//! 1. the batch is checked as for type 1, and each change row becomes an open interval or a tombstone;
//! 2. for each key of the batch, the stored rows from the one before its oldest change on are read from both tables;
//! 3. a closed interval with a change inside is split into an open head and a tail, which stands for its end;
//! 4. of rows at one sequence the last in [`order`] stays;
//! 5. starts and ends are set anew from the neighbours, tails that closed nothing become tombstones;
//! 6. the auxiliary table is merged, then the target.
//!
//! The merges compute these rows anew each time they read them. A row the first merge takes out of the auxiliary table
//! is therefore only marked with the batch's id, and read by this batch as if it were there; a later batch deletes it.
//! So the second merge, and a replay of the batch after a stop, see the same rows. This needs batch ids that are the
//! same in a replay and new for a new batch.
//!
//! Differences from Spark 4.3.0, whose results are in `tests/fixtures/spark-4.3.0/auto-cdc-scd2.json`:
//! - Spark keeps any of several upserts of a key at one sequence. Here a stored row stays, and in one batch the row
//!   whose JSON text is greater.
//! - Spark fails on a sequence that is a struct (`DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION`). It is applied here.
//! - A stored row of an unknown shape fails the batch with `USER_RAISED_EXCEPTION`, in Spark with `INTERNAL_ERROR`.
//! - A stored open row without a record sequence fails a batch with its key. Spark passes over it, and the key can
//!   then have two open rows.

use krishiv_common::error::KrishivError;
use krishiv_types::DataType;

use super::tables::same_type;
use super::{
    CdcFlow, DELETED, END_AT, METADATA, SEQUENCE, SOURCE, START_AT, STORED, Shape, clause, column,
    history_columns, json_text, merge, same_keys, take,
};
use crate::catalog::quote_parts;
use crate::column::Column;
use crate::dataframe::{DataFrame, JoinType};
use crate::functions::{
    array, coalesce, col, concat_ws, explode, lag, last, lead, lit, lit_null, max, min,
    named_struct, raise_error, when,
};
use crate::partitions::internal;
use crate::session::Session;
use crate::table_commands::{ClauseKind, MergeFrameAction, MergeFrameClause};
use crate::window::WindowSpec;

/// The field of the metadata: the sequence of the change the row's values are from.
pub(super) const RECORD_START_AT: &str = "__RECORD_START_AT";
/// The batch that took a row out of the auxiliary table.
pub(super) const DELETED_BY: &str = "__spark_autocdc_deleted_by_batch_id";

// Columns of the frames between the tables.
const TEXT: &str = "__spark_autocdc_text";
const MINIMUM: &str = "__spark_autocdc_min_sequence";
const CUTOFF: &str = "__spark_autocdc_cutoff";
const IS_SPLIT: &str = "__spark_autocdc_is_split";
const IS_TAIL: &str = "__spark_autocdc_is_tail";
const NEXT: &str = "__spark_autocdc_next";
const FIRST: &str = "__spark_autocdc_first";
const CONTINUES: &str = "__spark_autocdc_continues";
const CONTINUED: &str = "__spark_autocdc_continued";
const RUN_START: &str = "__spark_autocdc_run_start";
const CLOSED_AT: &str = "__spark_autocdc_closed_at";
/// Whether a row goes to the auxiliary table.
const HIDDEN: &str = "__spark_autocdc_hidden";
/// Whether the target's merge deletes a row.
const GONE: &str = "__spark_autocdc_gone";

/// The metadata of a row with the sequence `sequence`.
pub(super) fn metadata(sequence: Column) -> Column {
    named_struct([lit(RECORD_START_AT), sequence])
}

/// What type 2 adds to the user's columns in the target, from a frame [`super::typed`] made.
pub(super) fn target_columns() -> [Column; 3] {
    [
        col(SEQUENCE).alias(START_AT),
        when(col(DELETED), col(SEQUENCE)).alias(END_AT),
        metadata(col(SEQUENCE)).alias(METADATA),
    ]
}

/// The columns that say what a row stands for.
#[derive(Clone)]
struct Interval {
    record: Column,
    start: Column,
    end: Column,
}

impl Interval {
    /// The columns of the frame known as `frame`, or of the only one.
    fn of(frame: Option<&str>) -> Self {
        let at = |parts: &[&str]| {
            let parts: Vec<&str> = frame.into_iter().chain(parts.iter().copied()).collect();
            column(&parts)
        };
        Self {
            record: at(&[METADATA, RECORD_START_AT]),
            start: at(&[START_AT]),
            end: at(&[END_AT]),
        }
    }

    /// Where the row stands in time.
    fn effective(&self) -> Column {
        coalesce([self.record.clone(), self.end.clone()])
    }

    /// The end of a split interval.
    fn is_tail(&self) -> Column {
        let open = self.record.clone().is_null();
        open.and(self.start.clone().is_null())
            .and(self.end.clone().is_not_null())
    }

    fn has_start(&self) -> Column {
        let known = self.record.clone().is_not_null();
        known.and(self.start.clone().is_not_null())
    }

    fn is_closed_upsert(&self) -> Column {
        self.has_start()
            .and(self.end.clone().is_not_null())
            .and(self.record.clone().lt(self.end.clone()))
            .and(self.start.clone().lt(self.end.clone()))
            .and(self.start.clone().lt_eq(self.record.clone()))
    }

    fn is_upsert(&self) -> Column {
        let open = self
            .has_start()
            .and(self.end.clone().is_null())
            .and(self.start.clone().lt_eq(self.record.clone()));
        open.or(self.is_closed_upsert())
    }

    fn is_tombstone(&self) -> Column {
        self.has_start()
            .and(self.end.clone().is_not_null())
            .and(self.start.clone().eq(self.record.clone()))
            .and(self.end.clone().eq(self.record.clone()))
    }
}

/// The rows of a key in time. Of rows at one sequence the last one counts: a delete after an upsert, a stored row
/// after one of the batch, and a copy with an older start or an end after one without.
fn order(keys: &[String]) -> WindowSpec {
    let row = Interval::of(None);
    WindowSpec::new()
        .partition_by(keys.iter().map(|key| column(&[key])))
        .order_by([
            row.effective().asc_nulls_first(),
            row.is_tail().desc_nulls_last(),
            row.is_upsert().desc_nulls_last(),
            // The engine orders a struct only with NULL as the smallest value, so these two say it on their own.
            row.start.clone().is_null().desc(),
            row.start.desc(),
            row.end.clone().is_null().desc(),
            row.end.desc(),
            // Only rows of the batch have a text.
            col(TEXT).asc_nulls_last(),
        ])
}

/// A table of the flow as one batch reads it.
struct Stored {
    rows: DataFrame,
    columns: Vec<(String, DataType)>,
}

impl Stored {
    async fn read(session: &Session, table: &[String]) -> Result<Self, KrishivError> {
        let rows = session.table(&quote_parts(table));
        Ok(Self {
            columns: columns(&rows).await?,
            rows,
        })
    }
}

async fn columns(rows: &DataFrame) -> Result<Vec<(String, DataType)>, KrishivError> {
    let schema = rows.schema().await?;
    let fields = schema.fields().iter();
    fields
        .map(|f| Ok((f.name().clone(), DataType::from_arrow_field(f)?)))
        .collect()
}

/// What the two merges of one batch read.
pub(super) struct Frames {
    batch: i64,
    keys: Vec<String>,
    /// The columns of the target.
    all: Vec<String>,
    /// The rows of the keys of the batch as they are after it, each with [`HIDDEN`].
    rows: DataFrame,
    /// The stored rows that `rows` stands for.
    old_auxiliary: DataFrame,
    old_target: DataFrame,
}

impl CdcFlow {
    /// Applies the checked change rows `typed` of batch `batch` to the history.
    pub(super) async fn apply_type2(
        &self,
        session: &Session,
        batch: u64,
        typed: &DataFrame,
        shape: &Shape,
    ) -> Result<(), KrishivError> {
        let frames = self.frames(session, batch, typed, shape).await?;
        // The auxiliary table first, as for type 1. The target's rows are computed after it, from the marked rows too.
        self.merge_auxiliary(session, &frames).await?;
        self.merge_target(session, &frames).await
    }

    pub(super) async fn merge_auxiliary(
        &self,
        session: &Session,
        frames: &Frames,
    ) -> Result<(), KrishivError> {
        merge(
            session,
            &self.auxiliary,
            &frames.auxiliary_changes(),
            |table| auxiliary_merge(table, frames.batch, &frames.all, &frames.keys),
        )
        .await
    }

    async fn merge_target(&self, session: &Session, frames: &Frames) -> Result<(), KrishivError> {
        merge(session, &self.target, &frames.target_changes(), |table| {
            target_merge(table, &frames.all, &frames.keys)
        })
        .await
    }

    pub(super) async fn frames(
        &self,
        session: &Session,
        batch: u64,
        typed: &DataFrame,
        shape: &Shape,
    ) -> Result<Frames, KrishivError> {
        let batch = i64::try_from(batch)
            .map_err(|_| internal(format!("batch {batch} of an AUTO CDC flow is out of range")))?;
        let target = Stored::read(session, &self.target).await?;
        let changes = self.incoming(typed, shape, &target).await?;

        let mut all: Vec<String> = target.columns.into_iter().map(|(name, _)| name).collect();
        // A column of the batch that the tables do not have makes the merge fail. It is never left out in silence.
        let new = shape.selected.iter().filter(|name| !self.names(&all, name));
        let new: Vec<String> = new.cloned().collect();
        all.extend(new);
        let framework = [START_AT, END_AT, METADATA].map(str::to_owned);
        let users: Vec<String> = all
            .iter()
            // A declared target can spell them in another letter case.
            .filter(|name| !self.names(&framework, name))
            .cloned()
            .collect();
        // Over all columns of the target, so a column the batch does not have is compared too.
        let tracked = history_columns(&self.spec, &shape.keys, &users)?;

        let marked = col(DELETED_BY);
        let live = marked.clone().is_null().or(marked.eq(lit(batch)));
        let old_target = target.rows;
        let old_auxiliary = session
            .table(&quote_parts(&self.auxiliary))
            .filter(live)
            .drop([DELETED_BY]);

        let cutoff = cutoff(&changes, &old_auxiliary, &old_target, &shape.keys);
        let affected = |rows: &DataFrame| {
            let position = Interval::of(Some(STORED)).effective();
            // A row without a position is read too, so that `well_formed` refuses it.
            let from = position
                .clone()
                .gt_eq(column(&[SOURCE, CUTOFF]))
                .or(position.is_null());
            rows.alias(STORED).join(
                &cutoff.alias(SOURCE),
                same_keys(&shape.keys, STORED, SOURCE).and(from),
                JoinType::LeftSemi,
            )
        };
        let (old_auxiliary, old_target) = (affected(&old_auxiliary), affected(&old_target));
        let together = changes
            .union_by_name(&old_auxiliary, true)
            .union_by_name(&old_target, true);
        let rows = split(&together, &all, &shape.keys)?;
        let rows = well_formed(&rows, batch)?;
        let rows = without_repeats(&rows, &shape.keys);
        let rows = history(&rows, &all, &tracked, &shape.keys)?;
        Ok(Frames {
            batch,
            keys: shape.keys.clone(),
            all,
            rows,
            old_auxiliary,
            old_target,
        })
    }

    fn names(&self, names: &[String], name: &str) -> bool {
        let same = |n: &String| super::same_name(n, name, self.spec.case_sensitive);
        names.iter().any(same)
    }

    /// The change rows in the form of the target's rows, in the types the target stores, and with [`TEXT`].
    async fn incoming(
        &self,
        typed: &DataFrame,
        shape: &Shape,
        target: &Stored,
    ) -> Result<DataFrame, KrishivError> {
        let given = columns(typed).await?;
        // A table format can store an integer wider than the source has it.
        let stored = |name: &str, value: Column, source: &str| {
            let is = |n: &str, other: &str| super::same_name(n, other, self.spec.case_sensitive);
            let from = given.iter().find(|(n, _)| is(n, source));
            let to = target.columns.iter().find(|(n, _)| is(n, name));
            match (from, to) {
                (Some((_, from)), Some((_, to))) if from != to && same_type(to, from) => {
                    value.cast(to.clone())
                }
                _ => value,
            }
        };
        let users = shape
            .selected
            .iter()
            .map(|name| stored(name, column(&[name]), name).alias(name));
        let sequence = || stored(START_AT, col(SEQUENCE), SEQUENCE);
        Ok(typed.select(users.chain([
            sequence().alias(START_AT),
            when(col(DELETED), sequence()).alias(END_AT),
            metadata(sequence()).alias(METADATA),
            json_text(&shape.source).alias(TEXT),
        ])))
    }
}

/// From where on each key of the batch is worked on: its newest stored row before the oldest change, which that
/// change can close, or the oldest change itself.
fn cutoff(
    changes: &DataFrame,
    auxiliary: &DataFrame,
    target: &DataFrame,
    keys: &[String],
) -> DataFrame {
    let named = || keys.iter().map(|key| column(&[key]));
    let minimum = changes
        .group_by(named())
        .agg([min(Interval::of(None).record).alias(MINIMUM)]);
    let positions = |rows: &DataFrame| {
        rows.select(named().chain([Interval::of(None).effective().alias(SEQUENCE)]))
    };
    let stored = positions(auxiliary).union_by_name(&positions(target), false);
    let (oldest, position) = (column(&[SOURCE, MINIMUM]), column(&[STORED, SEQUENCE]));
    let before = when(position.clone().lt(oldest.clone()), position);
    let joined = minimum.alias(SOURCE).join(
        &stored.alias(STORED),
        same_keys(keys, SOURCE, STORED),
        JoinType::LeftOuter,
    );
    let columns = keys
        .iter()
        .map(|key| column(&[SOURCE, key]).alias(key))
        .chain([oldest.alias(MINIMUM), before.alias(CUTOFF)]);
    joined
        .select(columns)
        .group_by(named())
        .agg([coalesce([max(col(CUTOFF)), min(col(MINIMUM))]).alias(CUTOFF)])
}

/// Splits each closed interval that has another row inside into an open head and a tail.
fn split(rows: &DataFrame, all: &[String], keys: &[String]) -> Result<DataFrame, KrishivError> {
    let row = Interval::of(None);
    let next = lead(row.record.clone(), None, None).over(order(keys));
    let inside = col(NEXT).is_not_null().and(col(NEXT).lt(row.end.clone()));
    let is_split = coalesce([row.is_closed_upsert().and(inside), lit(false)]);
    let parts =
        when(col(IS_SPLIT), array([lit(false), lit(true)])).otherwise(array([lit(false)]))?;
    let names: Vec<&str> = all.iter().map(String::as_str).chain([TEXT]).collect();
    let named = || names.iter().map(|name| column(&[name]));
    let keeps_end = col(IS_TAIL).or(!col(IS_SPLIT));
    Ok(rows
        .with_columns([(NEXT, next)])
        .with_columns([(IS_SPLIT, is_split)])
        .select(named().chain([col(IS_SPLIT), explode(parts).alias(IS_TAIL)]))
        .with_columns([
            (START_AT, when(!col(IS_TAIL), row.start)),
            (END_AT, when(keeps_end, row.end)),
            (METADATA, metadata(when(!col(IS_TAIL), row.record))),
        ])
        .select(named()))
}

/// Fails the query at a row that is neither an interval nor a delete.
fn well_formed(rows: &DataFrame, batch: i64) -> Result<DataFrame, KrishivError> {
    let row = Interval::of(None);
    let text = |value: &Column| coalesce([value.clone().cast(DataType::String), lit("null")]);
    let message = concat_ws(
        "",
        [
            lit(format!(
                "During SCD2 reconciliation of microbatch [id={batch}], encountered a post-decomposition row of \
                 unexpected shape: {RECORD_START_AT}="
            )),
            text(&row.record),
            lit(format!(", {START_AT}=")),
            text(&row.start),
            lit(format!(", {END_AT}=")),
            text(&row.end),
            lit("."),
        ],
    );
    let known = row.is_tail().or(row.is_tombstone()).or(row.is_upsert());
    let checked = when(known, lit(true)).otherwise(raise_error(message).cast(DataType::Boolean))?;
    Ok(rows.filter(checked))
}

/// Keeps the last of the rows at one sequence.
fn without_repeats(rows: &DataFrame, keys: &[String]) -> DataFrame {
    let row = Interval::of(None);
    let next = lead(row.effective(), None, None).over(order(keys));
    rows.with_columns([(NEXT, next)])
        .filter(!row.effective().eq_null_safe(col(NEXT)))
        .drop([NEXT])
}

/// Sets the starts and ends from the neighbours, and says which rows the target does not show.
fn history(
    rows: &DataFrame,
    all: &[String],
    tracked: &[String],
    keys: &[String],
) -> Result<DataFrame, KrishivError> {
    let row = Interval::of(None);
    let over = |value: Column| value.over(order(keys));
    let following = |value: &Column| over(lead(value.clone(), None, None));
    let next = Interval {
        record: following(&row.record),
        start: following(&row.start),
        end: following(&row.end),
    };
    // A run goes on while the tracked columns stay and no end comes before the next row.
    let unchanged = tracked.iter().fold(lit(true), |same, name| {
        let value = column(&[name]);
        same.and(value.clone().eq_null_safe(following(&value)))
    });
    let closes = |next: Column| {
        let ended = row.end.clone().is_not_null();
        coalesce([ended.and(row.end.clone().lt(next)), lit(false)])
    };
    let continues = row
        .is_upsert()
        .and(next.is_upsert())
        .and(!closes(following(&row.effective())))
        .and(unchanged);
    let rows = rows
        .with_columns([
            (NEXT, following(&row.effective())),
            (FIRST, over(lag(row.effective(), None, None)).is_null()),
            (CONTINUES, coalesce([continues, lit(false)])),
        ])
        .with_columns([(
            CONTINUED,
            coalesce([over(lag(col(CONTINUES), None, None)), lit(false)]),
        )]);

    // The oldest row read keeps its start: the run can have begun before it.
    let begins = when(col(FIRST), row.start.clone()).otherwise(row.record.clone())?;
    let head = when(row.is_upsert().and(!col(CONTINUED)), begins);
    let run_start = last(head, Some(true)).over(order(keys).rows_between(i64::MIN, 0));
    let start = when(row.is_upsert(), col(RUN_START)).otherwise(row.start.clone())?;
    let keeps_end = row.is_tail().or(col(NEXT).is_null()).or(closes(col(NEXT)));
    let end = when(keeps_end, row.end.clone()).otherwise(col(NEXT))?;
    // Within a run only the last row ends.
    let end = when(!col(CONTINUES), end);
    let rows = rows
        .with_columns([(RUN_START, run_start)])
        .with_columns([(START_AT, start), (END_AT, end)]);

    // A delete that closes the interval before it is told by that interval's end.
    let closed_at = over(lag(when(row.is_upsert(), row.end.clone()), None, None));
    let told = (!row.is_upsert()).and(col(CLOSED_AT).eq_null_safe(row.end.clone()));
    let every = all.iter().map(|name| column(&[name]));
    Ok(rows
        .with_columns([(CLOSED_AT, closed_at)])
        .filter(!told)
        // The tails that are left closed nothing either, and become tombstones.
        .with_columns([
            (HIDDEN, (!row.is_upsert()).or(col(CONTINUES))),
            (
                START_AT,
                coalesce([row.start.clone(), when(row.is_tail(), row.end.clone())]),
            ),
            (METADATA, metadata(row.effective())),
        ])
        .select(every.chain([col(HIDDEN)])))
}

impl Frames {
    /// The rows of one side of [`HIDDEN`].
    fn side(&self, hidden: bool) -> DataFrame {
        self.rows.filter(col(HIDDEN).eq(lit(hidden))).drop([HIDDEN])
    }

    /// What a merge reads: the rows of `new`, with `kept` in the column `mark`, and the rows of `old` that `new` does
    /// not have, with `gone` in it.
    fn changes(
        new: &DataFrame,
        old: &DataFrame,
        keys: &[String],
        (mark, kept, gone): (&str, Column, Column),
    ) -> DataFrame {
        let missing = old.alias(STORED).join(
            &new.alias(SOURCE),
            same_row(keys, STORED, SOURCE),
            JoinType::LeftAnti,
        );
        new.with_columns([(mark, kept)])
            .union_by_name(&missing.with_columns([(mark, gone)]), true)
            // Each merge reads the tables as they are then, never from a cache.
            .refreshing()
            .internal()
    }

    fn auxiliary_changes(&self) -> DataFrame {
        let none = lit_null().cast(DataType::Long);
        let mark = (DELETED_BY, none, lit(self.batch));
        Self::changes(&self.side(true), &self.old_auxiliary, &self.keys, mark)
    }

    fn target_changes(&self) -> DataFrame {
        let mark = (GONE, lit(false), lit(true));
        Self::changes(&self.side(false), &self.old_target, &self.keys, mark)
    }
}

/// Whether two rows are of one key and one sequence.
fn same_row(keys: &[String], left: &str, right: &str) -> Column {
    let record = |frame| Interval::of(Some(frame)).record;
    same_keys(keys, left, right).and(record(left).eq_null_safe(record(right)))
}

/// The assignments of an insert, and those of an update, which leaves the keys as they were first written.
type Assignments = Vec<(Vec<String>, Column)>;

fn assignments(all: &[&str], keys: &[String]) -> (Assignments, Assignments) {
    let is_key = |name: &str| keys.iter().any(|key| super::same_name(key, name, false));
    let updated: Vec<&str> = all.iter().copied().filter(|name| !is_key(name)).collect();
    (take(all), take(&updated))
}

/// What the auxiliary table's merge compares and does.
fn auxiliary_merge(
    table: &str,
    batch: i64,
    all: &[String],
    keys: &[String],
) -> (Column, Vec<MergeFrameClause>) {
    let all: Vec<&str> = all.iter().map(String::as_str).chain([DELETED_BY]).collect();
    let (insert, update) = assignments(&all, keys);
    let gone = || column(&[SOURCE, DELETED_BY]).is_not_null();
    let marked = column(&[table, DELETED_BY]);
    let earlier = marked.clone().is_not_null().and(!marked.eq(lit(batch)));
    let clauses = vec![
        clause(
            ClauseKind::Matched,
            gone(),
            MergeFrameAction::Update(take(&[DELETED_BY])),
        ),
        clause(
            ClauseKind::Matched,
            !gone(),
            MergeFrameAction::Update(update),
        ),
        clause(
            ClauseKind::NotMatched,
            !gone(),
            MergeFrameAction::Insert(insert),
        ),
        clause(
            ClauseKind::NotMatchedBySource,
            earlier,
            MergeFrameAction::Delete,
        ),
    ];
    (same_row(keys, table, SOURCE), clauses)
}

/// What the target's merge compares and does.
fn target_merge(table: &str, all: &[String], keys: &[String]) -> (Column, Vec<MergeFrameClause>) {
    let all: Vec<&str> = all.iter().map(String::as_str).collect();
    let (insert, update) = assignments(&all, keys);
    let gone = || column(&[SOURCE, GONE]);
    let clauses = vec![
        clause(ClauseKind::Matched, gone(), MergeFrameAction::Delete),
        clause(
            ClauseKind::Matched,
            !gone(),
            MergeFrameAction::Update(update),
        ),
        clause(
            ClauseKind::NotMatched,
            !gone(),
            MergeFrameAction::Insert(insert),
        ),
    ];
    (same_row(keys, table, SOURCE), clauses)
}
