// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder};
use arrow_array::{
    ArrayRef, Date32Array, Decimal128Array, Int64Array, StringArray, TimestampMicrosecondArray,
};

use super::*;

fn target(name: &str, modifier: i32) -> TargetType {
    TargetType {
        name: Some(name.to_owned()),
        modifier,
        text: name.to_owned(),
    }
}

fn numeric_target(precision: i32, scale: i32) -> TargetType {
    target("numeric", ((precision << 16) | (scale & 0x7ff)) + 4)
}

fn check(source: &ColumnType, target: &TargetType, array: &dyn Array) -> Result<(), ValueError> {
    fit(source, target).unwrap().check(array, false, None)
}

fn long(value: i64) -> ArrayRef {
    Arc::new(Int64Array::from(vec![value]))
}

fn text(value: &str) -> ArrayRef {
    Arc::new(StringArray::from(vec![value]))
}

#[test]
fn a_type_the_target_does_not_take_is_refused() {
    for (source, name) in [
        (ColumnType::Double, "float4"),
        (ColumnType::Long, "float8"),
        (ColumnType::Double, "numeric"),
        (ColumnType::String, "int4"),
        (ColumnType::String, "jsonb"),
        (ColumnType::Int, "text"),
        (ColumnType::Time(6), "time"),
        (ColumnType::Int, "_int4"),
        (ColumnType::Array(Box::new(ColumnType::Int)), "int4"),
        (ColumnType::Array(Box::new(ColumnType::Binary)), "_bytea"),
    ] {
        assert!(
            fit(&source, &target(name, -1)).is_none(),
            "{source:?} into {name}"
        );
    }
    let domain = TargetType {
        name: None,
        modifier: -1,
        text: "app.email".to_owned(),
    };
    assert!(fit(&ColumnType::String, &domain).is_none());
}

#[test]
fn a_narrower_number_is_checked() {
    let small = target("int2", -1);
    assert_eq!(check(&ColumnType::Long, &small, &long(32_767)), Ok(()));
    assert_eq!(
        check(&ColumnType::Long, &small, &long(32_768)),
        Err(ValueError::Range)
    );
    assert_eq!(
        check(&ColumnType::Long, &small, &long(-32_769)),
        Err(ValueError::Range)
    );
    assert_eq!(
        check(&ColumnType::Long, &target("int8", -1), &long(i64::MIN)),
        Ok(())
    );
}

#[test]
fn a_decimal_is_checked_after_the_server_would_round_it() {
    let decimal = |value: i128, scale: i8| {
        Decimal128Array::from(vec![value])
            .with_precision_and_scale(38, scale)
            .unwrap()
    };
    let source = ColumnType::Decimal(38, 2);
    let two = numeric_target(3, 1);
    assert_eq!(check(&source, &two, &decimal(9_994, 2)), Ok(()));
    assert_eq!(
        check(&source, &two, &decimal(9_995, 2)),
        Err(ValueError::Range)
    );
    assert_eq!(
        check(&source, &two, &decimal(-9_995, 2)),
        Err(ValueError::Range)
    );
    // More places in the target take digits from its precision.
    assert_eq!(
        check(&source, &numeric_target(4, 3), &decimal(999, 2)),
        Ok(())
    );
    assert_eq!(
        check(&source, &numeric_target(4, 3), &decimal(1_000, 2)),
        Err(ValueError::Range)
    );
    // numeric(2,-3) holds thousands up to 99000.
    assert_eq!(
        check(&ColumnType::Long, &numeric_target(2, -3), &long(99_499)),
        Ok(())
    );
    assert_eq!(
        check(&ColumnType::Long, &numeric_target(2, -3), &long(99_500)),
        Err(ValueError::Range)
    );
    let whole = ColumnType::Decimal(38, 38);
    let most = 10_i128.pow(38) - 1;
    assert_eq!(
        check(&whole, &numeric_target(1, 0), &decimal(most, 38)),
        Ok(())
    );
    assert_eq!(
        check(&whole, &target("numeric", -1), &decimal(most, 38)),
        Ok(())
    );
}

#[test]
fn a_text_is_checked_as_the_server_does() {
    let three = target("varchar", 7);
    assert_eq!(check(&ColumnType::String, &three, &text("äöü")), Ok(()));
    assert_eq!(check(&ColumnType::String, &three, &text("abc   ")), Ok(()));
    assert_eq!(
        check(&ColumnType::String, &three, &text("abcd")),
        Err(ValueError::Length)
    );
    let any = target("text", -1);
    assert_eq!(
        check(&ColumnType::String, &any, &text("a\0b")),
        Err(ValueError::Nul)
    );
}

#[test]
fn a_uuid_is_checked() {
    let uuid = target("uuid", -1);
    for good in [
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        "{A0EEBC999C0B4EF8BB6D6BB9BD380A11}",
        "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
    ] {
        assert_eq!(
            check(&ColumnType::String, &uuid, &text(good)),
            Ok(()),
            "{good}"
        );
    }
    for bad in [
        "",
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
        "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        "a0eebc999c0b4ef8bb6d6bb9bd380a11-",
        "a0eebc99--9c0b4ef8bb6d6bb9bd380a11",
        "a0e-ebc999c0b4ef8bb6d6bb9bd380a11",
        " a0eebc999c0b4ef8bb6d6bb9bd380a11",
    ] {
        assert_eq!(
            check(&ColumnType::String, &uuid, &text(bad)),
            Err(ValueError::Uuid),
            "{bad}"
        );
    }
}

#[test]
fn a_date_before_the_first_of_the_server_is_refused() {
    let date = target("date", -1);
    let days = |days: i32| Date32Array::from(vec![days]);
    assert_eq!(check(&ColumnType::Date, &date, &days(-2_400_000)), Ok(()));
    assert_eq!(
        check(&ColumnType::Date, &date, &days(-2_440_589)),
        Err(ValueError::Range)
    );
    assert_eq!(
        check(&ColumnType::Date, &date, &days(i32::MAX)),
        Err(ValueError::Range)
    );
    let moment = target("timestamptz", -1);
    let micros = |micros: i64| TimestampMicrosecondArray::from(vec![micros]).with_timezone("UTC");
    assert_eq!(
        check(&ColumnType::Timestamp, &moment, &micros(i64::MAX)),
        Ok(())
    );
    assert_eq!(
        check(&ColumnType::Timestamp, &moment, &micros(i64::MIN)),
        Err(ValueError::Range)
    );
}

#[test]
fn the_elements_of_an_array_are_checked() {
    let mut lists = ListBuilder::new(Int64Builder::new());
    lists.values().append_value(1);
    lists.values().append_null();
    lists.append(true);
    lists.append(false);
    lists.values().append_value(1 << 40);
    lists.append(true);
    let lists = lists.finish();
    let source = ColumnType::Array(Box::new(ColumnType::Long));
    let ints = target("_int4", -1);
    assert_eq!(check(&source, &ints, &lists.slice(0, 2)), Ok(()));
    assert_eq!(check(&source, &ints, &lists), Err(ValueError::Range));
}

#[test]
fn rows_that_are_deleted_are_not_checked() {
    let fitting = fit(&ColumnType::Long, &target("int4", -1)).unwrap();
    let values = Int64Array::from(vec![None, Some(1 << 40), Some(1)]);
    let gone = BooleanArray::from(vec![Some(true), Some(true), None]);
    assert_eq!(fitting.check(&values, true, Some(&gone)), Ok(()));
    assert_eq!(fitting.check(&values, true, None), Err(ValueError::Null));
    assert_eq!(fitting.check(&values, false, None), Err(ValueError::Range));
}

#[test]
fn a_type_that_makes_two_values_one_is_no_key() {
    let key = |source: ColumnType, target: &TargetType| fit(&source, target).unwrap().key;
    let micros = target("timestamptz", -1);
    assert_eq!(key(ColumnType::Timestamp, &micros), Some(KeyForm::Exact));
    assert_eq!(key(ColumnType::TimestampNtz, &micros), None);
    assert_eq!(key(ColumnType::Timestamp, &target("timestamptz", 3)), None);
    assert_eq!(
        key(ColumnType::Decimal(10, 2), &numeric_target(10, 2)),
        Some(KeyForm::Exact)
    );
    assert_eq!(
        key(ColumnType::Decimal(10, 2), &numeric_target(10, 1)),
        None
    );
    assert_eq!(
        key(ColumnType::String, &target("varchar", 9)),
        Some(KeyForm::Limited(5))
    );
    assert_eq!(
        key(ColumnType::String, &target("varchar", -1)),
        Some(KeyForm::Exact)
    );
    assert_eq!(
        key(ColumnType::String, &target("bpchar", 9)),
        Some(KeyForm::Padded)
    );
}
