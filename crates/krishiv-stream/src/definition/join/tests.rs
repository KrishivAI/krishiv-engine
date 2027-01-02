// SPDX-License-Identifier: Apache-2.0
//! Which edits of a join change its hashes, and pinned values.

use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_exec::physical::{
    OperatorId, StreamJoinEnd, StreamJoinKey, StreamJoinSide, StreamJoinTime,
};
use krishiv_plan::AttrId;
use krishiv_types::DataType;
use krishiv_types::stream::SourceId;

use super::super::tests::{greater, source};
use super::*;
use crate::lower::tests::leaf;

/// What an edit changes, and the edit.
type Edit = (&'static str, fn(&mut StreamSymmetricJoinPlan));

const fn column(column: usize) -> StreamJoinColumn {
    StreamJoinColumn {
        column,
        field: None,
    }
}

const fn key(left: usize, right: usize) -> StreamJoinKey {
    StreamJoinKey {
        left: column(left),
        right: column(right),
        data_type: DataType::Long,
        null_safe: false,
    }
}

const fn within(offset_us: i64) -> StreamJoinRange {
    StreamJoinRange {
        lower: Some(StreamJoinEnd {
            offset_us: -offset_us,
            strict: false,
        }),
        upper: Some(StreamJoinEnd {
            offset_us,
            strict: false,
        }),
    }
}

/// `left JOIN right ON left.a = right.a` with the second columns as event times, 5 microseconds apart at most.
fn plan() -> StreamSymmetricJoinPlan {
    let side = || StreamJoinSide {
        input: Box::new(leaf()),
        time: Some(StreamJoinTime {
            column: 1,
            window: false,
            late: true,
            keep_null: false,
        }),
        predicate: None,
    };
    StreamSymmetricJoinPlan {
        operator_id: OperatorId(7),
        join_type: StreamJoinType::Inner,
        left: side(),
        right: side(),
        keys: vec![key(0, 0)],
        bound: StreamJoinBound::Time {
            left: within(5),
            right: within(5),
        },
        residual: None,
    }
}

/// The lineage, the detail and the rows of the edited [`plan`].
fn hashes(edit: impl FnOnce(&mut StreamSymmetricJoinPlan)) -> (u64, u64, Definition) {
    let (left, right) = (source(&["a", "b"], false), source(&["a", "c"], false));
    let mut plan = plan();
    edit(&mut plan);
    let (hashes, rows) = Definition::join(&left, &right, &plan).unwrap();
    (hashes.lineage, hashes.detail, rows)
}

fn residual(than: i64) -> Option<Residual> {
    Some(Residual {
        layout: (0..4).map(AttrId).collect(),
        conjuncts: vec![greater(3, than)],
    })
}

/// Spark goes on from the state of most of these, so they are never another operator.
#[test]
fn another_type_or_range_or_condition_changes_the_detail_alone() {
    let first = hashes(|_| ());
    let edits: [Edit; 7] = [
        ("outer", |p| p.join_type = StreamJoinType::LeftOuter),
        ("semi", |p| p.join_type = StreamJoinType::LeftSemi),
        ("range", |p| {
            p.bound = StreamJoinBound::Time {
                left: within(6),
                right: within(5),
            };
        }),
        ("key bound", |p| p.bound = StreamJoinBound::Key(0)),
        ("residual", |p| p.residual = residual(1)),
        ("no late rows", |p| {
            p.right.time.as_mut().unwrap().late = false;
        }),
        ("side condition", |p| {
            p.left.predicate = Some(Residual {
                layout: vec![AttrId(0), AttrId(1)],
                conjuncts: vec![greater(0, 1)],
            });
        }),
    ];
    let mut details = vec![first.1];
    for (what, edit) in edits {
        let other = hashes(edit);
        assert_eq!(other.0, first.0, "{what}");
        assert_ne!(other.2.rows, first.2.rows, "{what}: the rows above");
        assert!(!details.contains(&other.1), "{what}");
        details.push(other.1);
    }
    let other = hashes(|p| p.residual = residual(2));
    assert!(!details.contains(&other.1), "the residual's literal");
}

#[test]
fn another_key_or_side_changes_the_lineage() {
    let first = hashes(|_| ());
    let edits: [Edit; 4] = [
        ("column", |p| p.keys = vec![key(0, 1)]),
        ("more keys", |p| p.keys.push(key(1, 1))),
        ("null safe", |p| p.keys[0].null_safe = true),
        ("field", |p| p.keys[0].left.field = Some(0)),
    ];
    for (what, edit) in edits {
        assert_ne!(hashes(edit).0, first.0, "{what}");
    }
    // Two sources: the sides of a join of one source on one column are the same rows and keys, turned or not.
    let left = source(&["a", "b"], false);
    let fields = ["a", "c"].map(|name| Field::new(name, ArrowType::Int64, false));
    let right = Definition::source(SourceId(1), &Schema::new(fields.to_vec())).unwrap();
    let straight = Definition::join(&left, &right, &plan()).unwrap().0;
    let turned = Definition::join(&right, &left, &plan()).unwrap().0;
    assert_ne!(turned.lineage, straight.lineage, "the sides");
}

#[test]
fn a_join_has_the_columns_of_both_sides_and_a_semi_join_those_of_the_left() {
    let (left, right) = (source(&["a", "b"], false), source(&["a", "c"], false));
    let both: Vec<_> = left.columns.iter().chain(&right.columns).copied().collect();
    assert_eq!(hashes(|_| ()).2.columns, both);
    let semi = hashes(|p| p.join_type = StreamJoinType::LeftSemi).2;
    assert_eq!(semi.columns, left.columns);
}

#[test]
fn a_key_that_is_not_there_is_an_error() {
    let rows = source(&["a"], false);
    Definition::join(&rows, &rows, &plan()).unwrap_err();
}

/// The state holds whole rows: a stored column that is computed in another way is another state, also one that is
/// neither a key nor the event time.
#[test]
fn another_column_of_a_side_changes_the_detail() {
    let (left, right) = (
        source(&["a", "b", "d"], false),
        source(&["a", "c", "e"], false),
    );
    let first = Definition::join(&left, &right, &plan()).unwrap().0;
    for side in 0..2 {
        for edit in ["another", "more"] {
            let mut sides = [left.clone(), right.clone()];
            match edit {
                "another" => {
                    sides[side].columns[2] = sides[side].columns[2].map(|hash| hash ^ 1);
                }
                _ => sides[side].columns.push(Column::of(1)),
            }
            let hashes = Definition::join(&sides[0], &sides[1], &plan()).unwrap().0;
            assert_eq!(hashes.lineage, first.lineage, "{side} {edit}");
            assert_ne!(hashes.detail, first.detail, "{side} {edit}");
        }
    }
}

/// As for the other operators: the size of a tumbling window in a stored column, a key, or a filter below is in the
/// detail alone, and an operator above the join still has the same input.
#[test]
fn a_tumbling_window_of_another_size_changes_the_detail_alone() {
    let (left, right) = (source(&["a", "b"], false), source(&["a", "c"], false));
    let sized = |column: Column, size: u128| Column {
        exact: column.hash ^ size,
        ..column
    };
    let edits: [fn(&mut Definition) -> &mut Column; 3] = [
        |d| &mut d.columns[0],
        |d| &mut d.columns[1],
        |d| &mut d.rows,
    ];
    for side in 0..2 {
        for (at, edit) in edits.iter().enumerate() {
            let [ten, twenty] = [10, 20].map(|size| {
                let mut sides = [left.clone(), right.clone()];
                let column = edit(&mut sides[side]);
                *column = sized(*column, size);
                Definition::join(&sides[0], &sides[1], &plan()).unwrap()
            });
            assert_eq!(ten.0.lineage, twenty.0.lineage, "{side} {at}");
            assert_ne!(ten.0.detail, twenty.0.detail, "{side} {at}");
            assert_eq!(ten.1.rows, twenty.1.rows, "{side} {at}: the rows above");
        }
    }
}

/// Checkpoints store these hashes: a value that changes makes every join in them another operator.
#[test]
fn the_stored_values_of_a_join_never_change() {
    let stored = [
        hashes(|_| ()),
        hashes(|p| {
            p.join_type = StreamJoinType::LeftOuter;
            p.bound = StreamJoinBound::Key(0);
            p.residual = residual(1);
        }),
    ]
    .map(|(lineage, detail, _)| (lineage, detail));
    assert_eq!(
        stored,
        [
            (12_740_055_064_925_751_889, 16_965_240_723_094_420_348),
            (12_740_055_064_925_751_889, 11_686_545_849_923_445_474),
        ]
    );
}

/// The rows of a stream `a, b` joined on `a` with the first column of a table `k, x, x`, after `edit`.
fn with_table(edit: impl FnOnce(&mut HashJoinPlan)) -> Definition {
    let mut plan = crate::static_join::tests::join(JoinType::Inner, 1).join;
    edit(&mut plan);
    let table = ["k", "x", "x"].map(|name| Field::new(name, ArrowType::Int64, true));
    let table = Schema::new(table.to_vec());
    source(&["a", "b"], false)
        .static_join(&plan, &table)
        .unwrap()
}

/// What an edit of a stream-static join changes, and the edit.
type StaticEdit = (&'static str, fn(&mut HashJoinPlan));

#[test]
fn each_part_of_a_stream_static_join_is_part_of_its_rows() {
    let edits: [StaticEdit; 8] = [
        ("outer", |p| p.join_type = JoinType::LeftOuter),
        ("semi", |p| p.join_type = JoinType::LeftSemi),
        ("one match", |p| p.single_match = true),
        ("null safe", |p| p.null_safe = vec![true]),
        ("stream key", |p| p.probe_keys = vec![1]),
        ("table key", |p| p.build_keys = vec![1]),
        ("the other x", |p| p.build_keys = vec![2]),
        ("residual", |p| {
            p.residual = Some(Residual {
                layout: (0..5).map(AttrId).collect(),
                conjuncts: vec![greater(3, 1)],
            });
        }),
    ];
    let mut rows = vec![with_table(|_| ()).rows];
    for (what, edit) in edits {
        let other = with_table(edit).rows;
        assert!(!rows.contains(&other), "{what}");
        rows.push(other);
    }
}

/// A checkpoint of an aggregate above the join goes on when only the table's contents or plan changed.
#[test]
fn how_the_table_is_read_is_no_part_of_the_rows() {
    let other = with_table(|p| *p.build = leaf());
    assert_eq!(other, with_table(|_| ()));
}

#[test]
fn a_stream_static_join_has_the_columns_its_type_returns() {
    let stream = source(&["a", "b"], false).columns;
    for (join_type, more) in [
        (JoinType::Inner, 3),
        (JoinType::LeftOuter, 3),
        (JoinType::LeftSemi, 0),
        (JoinType::NullAwareAnti, 0),
        (JoinType::Existence, 1),
    ] {
        let columns = with_table(|p| p.join_type = join_type).columns;
        assert_eq!(columns[..2], stream[..], "{join_type:?}");
        assert_eq!(columns.len(), 2 + more, "{join_type:?}");
        let distinct: std::collections::HashSet<_> = columns.iter().map(|c| c.hash).collect();
        assert_eq!(distinct.len(), columns.len(), "{join_type:?}");
    }
}

/// The size of a tumbling window on the stream's side is told to the operators above, apart from the lineage.
#[test]
fn a_window_size_changes_the_exact_rows_of_a_stream_static_join_alone() {
    let plan = |join_type| {
        let mut plan = crate::static_join::tests::join(JoinType::Inner, 1).join;
        plan.join_type = join_type;
        plan
    };
    let table = Schema::new(vec![Field::new("k", ArrowType::Int64, true)]);
    let edits: [fn(&mut Definition) -> &mut Column; 2] =
        [|stream| &mut stream.rows, |stream| &mut stream.columns[0]];
    for edit in edits {
        let joined = |size: u128| {
            let mut stream = source(&["a", "b"], false);
            edit(&mut stream).exact ^= size;
            stream
                .static_join(&plan(JoinType::Existence), &table)
                .unwrap()
        };
        let (one, other) = (joined(1), joined(2));
        assert_eq!(one.rows.hash, other.rows.hash);
        assert_ne!(one.rows.exact, other.rows.exact);
        let (one, other) = (one.columns[2], other.columns[2]);
        assert_eq!(one.hash, other.hash);
        assert_ne!(one.exact, other.exact);
    }
}
