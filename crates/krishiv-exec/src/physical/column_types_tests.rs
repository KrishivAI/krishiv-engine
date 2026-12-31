// SPDX-License-Identifier: Apache-2.0
//! Tests of the column types read from a plan.

use super::*;

const LONG: Option<DataType> = Some(DataType::Long);
const TEXT: Option<DataType> = Some(DataType::String);

fn longs(n: usize) -> ColumnTypes {
    ColumnTypes::all(vec![LONG; n])
}

/// A build column after a probe of unknown width has no known place: naming it would give a key
/// another column's type.
#[test]
fn nothing_is_known_after_an_unknown_number_of_columns() {
    let probe = longs(1).then_unknown();
    let joined = join_types(JoinType::Inner, probe, || ColumnTypes::all(vec![TEXT]));
    assert_eq!(joined.get(0), LONG.as_ref());
    assert_eq!(joined.get(1), None);
    assert_eq!(joined, longs(1).then_unknown());
    assert_eq!(
        longs(1).then_unknown().and_unknown(2),
        longs(1).then_unknown()
    );
}

#[test]
fn a_join_puts_the_build_columns_after_the_probe_columns_it_returns() {
    let join = |t| join_types(t, longs(2), || ColumnTypes::all(vec![TEXT])).known;
    assert_eq!(join(JoinType::Inner), [LONG, LONG, TEXT]);
    assert_eq!(join(JoinType::FullOuter), [LONG, LONG, TEXT]);
    assert_eq!(join(JoinType::LeftSemi), [LONG, LONG]);
    assert_eq!(join(JoinType::RightAnti), [TEXT]);
    let flag = Some(DataType::Boolean);
    assert_eq!(join(JoinType::Existence), [LONG, LONG, flag]);
}

#[test]
fn a_column_added_without_a_type_keeps_its_place() {
    let t = longs(1).and_unknown(1).and(ColumnTypes::all(vec![TEXT]));
    assert_eq!(t.known, [LONG, None, TEXT]);
    assert_eq!(t.select([2, 1, 9].into_iter()).known, [TEXT, None, None]);
}

#[test]
fn branches_give_only_the_types_they_agree_on() {
    let a = ColumnTypes::all(vec![LONG, TEXT]);
    let b = ColumnTypes::all(vec![LONG, LONG]);
    let both = ColumnTypes::agreed([a.clone(), b].into_iter());
    assert_eq!(both, ColumnTypes::all(vec![LONG, None]));
    // A branch that says nothing leaves nothing known.
    let none = ColumnTypes::agreed([a, ColumnTypes::default()].into_iter());
    assert_eq!((none.get(0), none.get(1)), (None, None));
}
