// SPDX-License-Identifier: Apache-2.0
//! The join of two streams (S13): [`PhysNode::StreamSymmetricJoin`].
//!
//! The rules are Spark 4.2.0's (`tests/spark-golden/streaming/join/README.md`, by number):
//! - The equalities between the sides are the keys. A window that is an event time is two keys, its start and its end.
//! - A key that is the event time of a side bounds both sides' state (rule 7), and every other condition is residual.
//! - Else comparisons of the two event times, each moved by a constant, give a range per side (rule 6). Of several
//!   comparisons for one end the loosest is the range's, as Spark's state watermark is the least of theirs, and the
//!   others stay in the residual: a row leaves the state, and an outer join returns it alone, when Spark's does.
//! - A condition over one side alone is that side's predicate (rule 16).
//!
//! - Event times compared as whole seconds (`CAST(lt AS LONG) > CAST(rt AS LONG) - 5`) give a range that holds every
//!   match, and stay in the residual, which checks the seconds.
//!
//! Known differences: Spark computes the value of a `BETWEEN` that is no column once, as a column that carries no
//! watermark, so that it bounds the state of that value's side only (rule 8) and an outer join never returns the other
//! side's rows alone; here both sides are bounded and those rows are returned. Whole seconds keep a row up to a second of event time longer than Spark does, so an outer join
//! returns it alone that much later. Offsets of a day or more give no range in a time zone that is no fixed offset: a
//! day there is not always 24 hours.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_plan::event_time::EventTimes;
use krishiv_plan::{AttrId, Builtin, Expr, ExprNode, JoinKind, Literal, LogicalPlan};
use krishiv_types::{DataType, StructType};

use super::build::{Planned, Planner, column_of, internal, list, unsupported};
use super::explain::ExplainNode;
use super::join::{builtin, equality, reads, sides, split_and};
use super::properties::Placement;
use crate::error::Result;
use crate::physical::{
    PhysNode, Residual, StreamJoinBound, StreamJoinColumn, StreamJoinEnd, StreamJoinKey,
    StreamJoinRange, StreamJoinSide, StreamJoinTime, StreamJoinType, StreamSymmetricJoinPlan,
};

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// The two expressions of an equality, left and right, and whether it is null-safe.
type KeyExprs = (Arc<Expr>, Arc<Expr>, bool);

/// The column of a side that carries its watermark.
#[derive(Clone, Copy)]
struct Marked {
    id: AttrId,
    column: usize,
    window: bool,
}

/// `left time - right time` is at least (`lower`) or at most the end's offset.
#[derive(Clone, Copy)]
struct Distance {
    lower: bool,
    end: StreamJoinEnd,
    /// The end says all that the comparison does, which then need not be checked.
    exact: bool,
}

/// The time bounds of a join and what they are made of.
struct Bounds {
    bound: StreamJoinBound,
    left: Option<StreamJoinTime>,
    right: Option<StreamJoinTime>,
    /// The conjuncts the bound does not check.
    rest: Vec<Arc<Expr>>,
}

impl Planner<'_> {
    /// The join of the streams `planned`, which `logical` were planned to.
    pub(super) fn stream_join(
        &mut self,
        logical: (&LogicalPlan, &LogicalPlan),
        planned: (Planned, Planned),
        kind: JoinKind,
        on: Option<&Arc<Expr>>,
    ) -> Result<Planned> {
        let join_type = match kind {
            JoinKind::Inner | JoinKind::Cross => StreamJoinType::Inner,
            JoinKind::LeftOuter => StreamJoinType::LeftOuter,
            JoinKind::RightOuter => StreamJoinType::RightOuter,
            JoinKind::FullOuter => StreamJoinType::FullOuter,
            JoinKind::LeftSemi => StreamJoinType::LeftSemi,
            _ => return Err(unsupported("this type of join of two streams")),
        };
        let (left, right) = planned;
        let left_ids: HashSet<AttrId> = left.layout.iter().copied().collect();
        let right_ids: HashSet<AttrId> = right.layout.iter().copied().collect();
        let mut conjuncts = Vec::new();
        if let Some(on) = on {
            split_and(on, &mut conjuncts);
        }
        let mut keys = Vec::new();
        let mut others: Vec<Arc<Expr>> = Vec::new();
        for c in conjuncts {
            let key = equality(c).and_then(|(l, r, null_safe)| {
                sides(l, r, &left_ids, &right_ids).map(|(l, r)| (l, r, null_safe))
            });
            match key {
                Some(key) => keys.push(key),
                None => others.push(Arc::new(c.clone())),
            }
        }
        if keys.is_empty() {
            return Err(unsupported("a join of two streams without an equality"));
        }

        let marks = (marked(logical.0, &left)?, marked(logical.1, &right)?);
        let exprs = |side: fn(&KeyExprs) -> &Arc<Expr>| -> Vec<Arc<Expr>> {
            keys.iter().map(|key| Arc::clone(side(key))).collect()
        };
        let (left_exprs, right_exprs) = (exprs(|k| &k.0), exprs(|k| &k.1));
        let (left, left_keys) = self.with_columns(left, &left_exprs)?;
        let (right, right_keys) = self.with_columns(right, &right_exprs)?;
        let (left, left_keys, right, right_keys) =
            self.unify_join_keys(left, left_keys, right, right_keys)?;
        let pairs: Vec<KeyPair> = (left_keys.into_iter().zip(right_keys).zip(&keys))
            .map(|((left, right), key)| KeyPair {
                left,
                right,
                null_safe: key.2,
            })
            .collect();
        let (parts, timed) = key_parts(&pairs, (&left, &right), marks, join_type)?;

        // What reads one side only is checked on that side's rows; what reads no column, on both sides'.
        let mut predicates = (Vec::new(), Vec::new());
        let mut across = Vec::new();
        for c in others {
            let mut ids = HashSet::new();
            reads(&c, &mut ids);
            let (l, r) = (ids.is_subset(&left_ids), ids.is_subset(&right_ids));
            if l {
                predicates.0.push(Arc::clone(&c));
            }
            if r {
                predicates.1.push(Arc::clone(&c));
            }
            if !l && !r {
                if !(ids.iter()).all(|id| left_ids.contains(id) || right_ids.contains(id)) {
                    return Err(unsupported("a subquery in the join of two streams"));
                }
                across.push(c);
            }
        }

        let Bounds {
            bound,
            left: left_time,
            right: right_time,
            rest,
        } = match timed {
            Some(timed) => key_bound(&timed, (&left, &right), marks, join_type, across)?,
            None => self.range_bound(marks, join_type, across),
        };
        let operator_id = self
            .next_stream_operator(&left.node)
            .ok_or_else(|| internal("a stream join over rows that are no stream"))?;
        let schema = joined_schema(join_type, &left.schema, &right.schema);
        let both: Vec<AttrId> = left.layout.iter().chain(&right.layout).copied().collect();
        let layout = match join_type {
            StreamJoinType::LeftSemi => left.layout.clone(),
            _ => both.clone(),
        };
        let detail = format!(
            "{join_type:?}, left keys={}, right keys={}, {}",
            list(&left_exprs),
            list(&right_exprs),
            bound_text(&bound)
        );
        let plan = StreamSymmetricJoinPlan {
            operator_id,
            join_type,
            keys: parts,
            bound,
            residual: residual(both, rest),
            left: StreamJoinSide {
                predicate: residual(left.layout, predicates.0),
                input: Box::new(left.node),
                time: left_time,
            },
            right: StreamJoinSide {
                predicate: residual(right.layout, predicates.1),
                input: Box::new(right.node),
                time: right_time,
            },
        };
        if let Some(fault) = plan.fault() {
            return Err(internal(fault));
        }
        Ok(Planned {
            node: PhysNode::StreamSymmetricJoin(Box::new(plan)),
            schema,
            layout,
            explain: ExplainNode::new(
                "StreamSymmetricJoin",
                detail,
                vec![left.explain, right.explain],
            ),
            sites: Vec::new(),
            placement: Placement::Unknown,
            ordering: Vec::new(),
        })
    }

    /// The bounds of a join without an event time in its keys: what `across`, the conjuncts over both sides, says of
    /// the two event times.
    fn range_bound(
        &self,
        marks: (Option<Marked>, Option<Marked>),
        join_type: StreamJoinType,
        across: Vec<Arc<Expr>>,
    ) -> Bounds {
        let mut lower: Option<StreamJoinEnd> = None;
        let mut upper: Option<StreamJoinEnd> = None;
        let mut rest = Vec::new();
        // A range needs the watermark of the other side on each side, so both.
        if let (Some(l), Some(r)) = marks {
            let across: Vec<_> = (across.into_iter())
                .map(|c| (self.distance(&c, l, r), c))
                .collect();
            for (distance, _) in &across {
                match distance {
                    Some(d) if d.lower => lower = Some(looser(lower, d.end, true)),
                    Some(d) => upper = Some(looser(upper, d.end, false)),
                    None => {}
                }
            }
            for (distance, c) in across {
                let chosen = distance.is_some_and(|d| {
                    let end = if d.lower { lower } else { upper };
                    d.exact && end == Some(d.end)
                });
                if !chosen {
                    rest.push(c);
                }
            }
        } else {
            rest = across;
        }
        let mirrored = |end: Option<StreamJoinEnd>| {
            end.map(|e| StreamJoinEnd {
                offset_us: -e.offset_us,
                strict: e.strict,
            })
        };
        let used = lower.is_some() || upper.is_some();
        let time = |mark: Option<Marked>, preserved: bool| {
            mark.map(|m| StreamJoinTime {
                column: m.column,
                window: m.window,
                late: true,
                // A NULL is in no range. Where no condition reads the time, the row can still match.
                keep_null: !used || preserved,
            })
        };
        let preserved = preserved(join_type);
        Bounds {
            bound: StreamJoinBound::Time {
                left: StreamJoinRange { lower, upper },
                right: StreamJoinRange {
                    lower: mirrored(upper),
                    upper: mirrored(lower),
                },
            },
            left: time(marks.0, preserved.0),
            right: time(marks.1, preserved.1),
            rest,
        }
    }

    /// What the comparison `e` says of the distance between the event times `l` and `r`, if it compares them.
    fn distance(&self, e: &Expr, l: Marked, r: Marked) -> Option<Distance> {
        // Windows compare by their start first, which says nothing of their ends: only keys bound a join on windows.
        if l.window || r.window {
            return None;
        }
        let (op, [a, b]) = builtin(e)? else {
            return None;
        };
        if let (Some(a), Some(b)) = (self.moved_time(a), self.moved_time(b)) {
            let (op, offset_us) = oriented(op, a, b, l, r)?;
            return distance_of(op, offset_us, true);
        }
        // Whole seconds of two times are less than a second nearer or farther than the times are: `floor(l) >=
        // floor(r) + k` is `floor(l) > floor(r) + (k - 1)`, and then `l > r + (k - 1)`.
        let (op, seconds) = oriented(op, moved_seconds(a)?, moved_seconds(b)?, l, r)?;
        let (op, seconds) = match op {
            Builtin::GtEq => (Builtin::Gt, seconds.checked_sub(1)?),
            Builtin::LtEq => (Builtin::Lt, seconds.checked_add(1)?),
            _ => (op, seconds),
        };
        distance_of(op, seconds.checked_mul(MICROS_PER_SECOND)?, false)
    }

    /// The timestamp column that `e` moves by a constant, and by how many microseconds.
    fn moved_time(&self, e: &Expr) -> Option<(AttrId, i64)> {
        if let Some(id) = column_of(e) {
            return Some((id, 0));
        }
        let (Builtin::TimestampAddInterval, [time, by]) = builtin(e)? else {
            return None;
        };
        let (id, moved) = self.moved_time(time)?;
        let by = micros(by)?;
        // A day of a zone with daylight saving time can have 23 or 25 hours.
        if by.checked_abs()? >= MICROS_PER_DAY && self.env.zone.is_none() {
            return None;
        }
        Some((id, moved.checked_add(by)?))
    }
}

/// `a op b`, of a column and what is added to it each, as `left op right + offset`, if the columns are `l` and `r`.
fn oriented(
    op: Builtin,
    a: (AttrId, i64),
    b: (AttrId, i64),
    l: Marked,
    r: Marked,
) -> Option<(Builtin, i64)> {
    if a.0 == l.id && b.0 == r.id {
        return Some((op, b.1.checked_sub(a.1)?));
    }
    if a.0 != r.id || b.0 != l.id {
        return None;
    }
    let flipped = match op {
        Builtin::Lt => Builtin::Gt,
        Builtin::LtEq => Builtin::GtEq,
        Builtin::Gt => Builtin::Lt,
        Builtin::GtEq => Builtin::LtEq,
        _ => return None,
    };
    Some((flipped, a.1.checked_sub(b.1)?))
}

/// What `left time op right time + offset_us` says of their distance.
fn distance_of(op: Builtin, offset_us: i64, exact: bool) -> Option<Distance> {
    // The other side's range has the negated offset.
    offset_us.checked_neg()?;
    let (lower, strict) = match op {
        Builtin::Gt => (true, true),
        Builtin::GtEq => (true, false),
        Builtin::Lt => (false, true),
        Builtin::LtEq => (false, false),
        _ => return None,
    };
    Some(Distance {
        lower,
        end: StreamJoinEnd { offset_us, strict },
        exact,
    })
}

/// The column of which `e` takes the whole seconds since the epoch, and how many seconds it adds.
fn moved_seconds(e: &Expr) -> Option<(AttrId, i64)> {
    if let ExprNode::Cast {
        expr,
        to: DataType::Long,
        ..
    } = &e.node
    {
        return Some((column_of(expr)?, 0));
    }
    let (op, [a, b]) = builtin(e)? else {
        return None;
    };
    let (moved, by) = match op {
        Builtin::Add => match whole(b) {
            Some(by) => (a, by),
            None => (b, whole(a)?),
        },
        Builtin::Subtract => (a, whole(b)?.checked_neg()?),
        _ => return None,
    };
    let (id, seconds) = moved_seconds(moved)?;
    Some((id, seconds.checked_add(by)?))
}

/// The value of a whole-number constant.
fn whole(e: &Expr) -> Option<i64> {
    match &e.node {
        ExprNode::Literal(Literal::Integer(n)) => Some(i64::from(*n)),
        ExprNode::Literal(Literal::Long(n)) => Some(*n),
        ExprNode::Cast {
            expr,
            to: DataType::Long,
            ..
        } => whole(expr),
        ExprNode::Resolved(_) => match builtin(e)? {
            (Builtin::Negative, [of]) => whole(of)?.checked_neg(),
            _ => None,
        },
        _ => None,
    }
}

/// The event time of `logical` among the columns it was planned to; one that nothing above reads is not there.
fn marked(logical: &LogicalPlan, planned: &Planned) -> Result<Option<Marked>> {
    let times = EventTimes::of(logical);
    let mut found = None;
    for c in logical.resolved_output().into_iter().flatten() {
        let column = planned.layout.iter().position(|id| *id == c.id);
        let (Some(column), Some(_)) = (column, times.delay_ms(logical, c.id)) else {
            continue;
        };
        let window = matches!(c.data_type, DataType::Struct(_));
        let mark = Marked {
            id: c.id,
            column,
            window,
        };
        // Spark's query starts and then fails with STREAM_FAILED.
        if found.replace(mark).is_some() {
            return Err(unsupported(
                "a join of two streams of which one has more than one event time column",
            ));
        }
    }
    Ok(found)
}

/// The columns of an equality.
struct KeyPair {
    left: usize,
    right: usize,
    null_safe: bool,
}

/// The key part that is an event time.
struct TimeKey {
    /// Its position among the parts.
    part: usize,
    left: usize,
    right: usize,
    window: bool,
    null_safe: bool,
}

/// The position of the event time in a struct that carries one: the field `end`, wherever it is.
fn event_time_field(of: &StructType) -> Option<usize> {
    of.fields().iter().position(|f| f.name() == "end")
}

/// The parts of the join key, and the one that is the event time of a side.
fn key_parts(
    pairs: &[KeyPair],
    (left, right): (&Planned, &Planned),
    marks: (Option<Marked>, Option<Marked>),
    join_type: StreamJoinType,
) -> Result<(Vec<StreamJoinKey>, Option<TimeKey>)> {
    let mut parts = Vec::with_capacity(pairs.len());
    let mut timed = None;
    for pair in pairs {
        let of = |planned: &Planned, column: usize| -> Result<DataType> {
            DataType::from_arrow_field(planned.schema.field(column))
        };
        let data_type = of(left, pair.left)?;
        let is = |mark: Option<Marked>, column| mark.is_some_and(|m| m.column == column);
        let (l, r) = (is(marks.0, pair.left), is(marks.1, pair.right));
        // Spark's keys of a `<=>` are other expressions, without a watermark, so that it keeps the rows for ever. That
        // returns the same rows only where both sides drop their late rows and none is returned alone.
        let time = if pair.null_safe {
            l && r && join_type == StreamJoinType::Inner
        } else {
            l || r
        };
        let first = parts.len();
        let mut part = |field, data_type, null_safe| {
            let of = |column| StreamJoinColumn { column, field };
            parts.push(StreamJoinKey {
                left: of(pair.left),
                right: of(pair.right),
                data_type,
                null_safe,
            });
        };
        // Where in the struct the event time is, if the key is a struct that carries one.
        let mut end = None;
        match (&data_type, of(right, pair.right)?) {
            (DataType::Struct(l), DataType::Struct(r)) => {
                if time {
                    // The fields are compared by position, and each side's event time is its field `end`.
                    end = event_time_field(l).filter(|&at| event_time_field(&r) == Some(at));
                    if end.is_none() {
                        return Err(unsupported(
                            "a join of two streams on structs whose event times, their `end` fields, are at \
                             different positions",
                        ));
                    }
                }
                // Structs are equal where NULL fields meet, which their fields as keys are only if NULL-safe, and then
                // NULL structs meet too. Those of an event time do not: their end is NULL, and its key is not NULL-safe.
                let whole = |s: &StructType| s.fields().iter().all(|f| !f.nullable());
                if !(time || (whole(l) && whole(&r))) {
                    return Err(unsupported(
                        "a join of two streams on a struct with nullable fields",
                    ));
                }
                for (at, field) in l.fields().iter().enumerate() {
                    let null_safe = pair.null_safe || time && Some(at) != end;
                    part(Some(at), field.data_type().clone(), null_safe);
                }
            }
            (_, _) => part(None, data_type, pair.null_safe),
        }
        if time && timed.is_none() {
            timed = Some(TimeKey {
                part: first + end.unwrap_or(0),
                left: pair.left,
                right: pair.right,
                window: end.is_some(),
                null_safe: pair.null_safe,
            });
        }
    }
    Ok((parts, timed))
}

/// The bounds of a join with the event time `key` in its keys. It is the event time of the side without a watermark
/// too, whose late rows are not dropped.
fn key_bound(
    key: &TimeKey,
    (left, right): (&Planned, &Planned),
    marks: (Option<Marked>, Option<Marked>),
    join_type: StreamJoinType,
    across: Vec<Arc<Expr>>,
) -> Result<Bounds> {
    let time = |mark: Option<Marked>, column: usize, planned: &Planned, preserved: bool| {
        if mark.is_some_and(|m| m.column != column) {
            return Err(unsupported(
                "a join of two streams on an event time that is not the other stream's",
            ));
        }
        // `window()` over an event time drops the rows without one before the join.
        let dropped = key.window && (mark.is_some() || !planned.schema.field(column).is_nullable());
        Ok(StreamJoinTime {
            column,
            window: key.window,
            late: mark.is_some(),
            keep_null: !dropped && (key.null_safe || preserved),
        })
    };
    let preserved = preserved(join_type);
    Ok(Bounds {
        bound: StreamJoinBound::Key(key.part),
        left: Some(time(marks.0, key.left, left, preserved.0)?),
        right: Some(time(marks.1, key.right, right, preserved.1)?),
        rest: across,
    })
}

/// The microseconds of a constant interval without months and days.
fn micros(e: &Expr) -> Option<i64> {
    match &e.node {
        ExprNode::Literal(
            Literal::DayTimeInterval { micros, .. }
            | Literal::CalendarInterval {
                months: 0,
                days: 0,
                micros,
            },
        ) => Some(*micros),
        _ => match builtin(e)? {
            (Builtin::Negative, [of]) | (Builtin::CalendarNegate, [of, ..]) => {
                micros(of)?.checked_neg()
            }
            _ => None,
        },
    }
}

/// The end of the two that more times are within.
fn looser(end: Option<StreamJoinEnd>, other: StreamJoinEnd, lower: bool) -> StreamJoinEnd {
    let Some(end) = end else {
        return other;
    };
    let wider = if lower {
        other.offset_us < end.offset_us
    } else {
        other.offset_us > end.offset_us
    };
    if wider || (other.offset_us == end.offset_us && end.strict) {
        other
    } else {
        end
    }
}

/// Whether the join returns the left and the right rows that match nothing.
fn preserved(join_type: StreamJoinType) -> (bool, bool) {
    match join_type {
        StreamJoinType::Inner | StreamJoinType::LeftSemi => (false, false),
        StreamJoinType::LeftOuter => (true, false),
        StreamJoinType::RightOuter => (false, true),
        StreamJoinType::FullOuter => (true, true),
    }
}

/// The output of the join: a side is nullable where the other one is preserved.
fn joined_schema(join_type: StreamJoinType, left: &SchemaRef, right: &SchemaRef) -> SchemaRef {
    if join_type == StreamJoinType::LeftSemi {
        return Arc::clone(left);
    }
    let (left_kept, right_kept) = preserved(join_type);
    let side = |schema: &SchemaRef, extended: bool| -> Vec<Field> {
        (schema.fields().iter())
            .map(|f| (f.as_ref().clone()).with_nullable(f.is_nullable() || extended))
            .collect()
    };
    let mut fields = side(left, right_kept);
    fields.extend(side(right, left_kept));
    Arc::new(Schema::new(fields))
}

fn residual(layout: Vec<AttrId>, conjuncts: Vec<Arc<Expr>>) -> Option<Residual> {
    (!conjuncts.is_empty()).then_some(Residual { layout, conjuncts })
}

/// The bound as `EXPLAIN` shows it.
fn bound_text(bound: &StreamJoinBound) -> String {
    let (lower, upper) = match bound {
        StreamJoinBound::Key(_) => return "state bounded by the event time in the key".to_owned(),
        StreamJoinBound::Time { left, .. } => (left.lower, left.upper),
    };
    let end = |end: StreamJoinEnd, op: &str| {
        let equal = if end.strict { "" } else { "=" };
        format!("left time {op}{equal} right time + {} us", end.offset_us)
    };
    let ends = [lower.map(|e| end(e, ">")), upper.map(|e| end(e, "<"))];
    let ends: Vec<_> = ends.into_iter().flatten().collect();
    if ends.is_empty() {
        "state not bounded".to_owned()
    } else {
        format!("state bounded by {}", ends.join(" and "))
    }
}
