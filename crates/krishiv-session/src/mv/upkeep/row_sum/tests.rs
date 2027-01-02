// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the kept row sum.

use arrow_array::{ArrayRef, Decimal128Array, Float64Array, Int32Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_types::batch::Weights;

use super::*;

type Row = (i32, Option<&'static str>);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("v", DataType::Utf8, true),
    ]))
}

fn batch(rows: &[Row]) -> RecordBatch {
    let keys = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let values: StringArray = rows.iter().map(|r| r.1).collect();
    RecordBatch::try_new(schema(), vec![Arc::new(keys), Arc::new(values)]).unwrap()
}

fn sum(rows: &[Row]) -> RowSum {
    let mut sum = RowSum::default();
    let summer = RowSummer::new(&schema()).unwrap();
    summer.add(&mut sum, &batch(rows)).unwrap();
    sum
}

fn change(key: Option<Vec<usize>>, rows: &[(Row, i64)]) -> MvDelta {
    let data: Vec<Row> = rows.iter().map(|r| r.0).collect();
    let weights = Weights::Column(rows.iter().map(|r| r.1).collect::<Vec<_>>().into());
    let rows = Batch::with_weights(batch(&data), weights).unwrap();
    MvDelta::new("mv", key, vec![rows]).unwrap()
}

fn after(before: RowSum, delta: &MvDelta) -> RowSum {
    let summer = RowSummer::new(&schema()).unwrap();
    summer.after(before, delta).unwrap()
}

#[test]
fn the_order_and_the_batches_of_the_rows_do_not_matter() {
    let rows = [(1, Some("a")), (2, None), (3, Some(""))];
    let summer = RowSummer::new(&schema()).unwrap();
    let mut split = RowSum::default();
    for row in rows.iter().rev() {
        summer.add(&mut split, &batch(&[*row])).unwrap();
    }
    assert_eq!(split, sum(&rows));
    assert_eq!(split.rows(), 3);
}

#[test]
fn copies_nulls_and_values_count() {
    let one = sum(&[(1, Some("a"))]);
    assert_ne!(one, sum(&[(1, Some("a")), (1, Some("a"))]));
    assert_ne!(one, sum(&[(1, Some("b"))]));
    assert_ne!(sum(&[(1, None)]), sum(&[(1, Some(""))]));
    // Two copies of one row are not two other rows.
    assert_ne!(
        sum(&[(1, Some("a")), (1, Some("a"))]),
        sum(&[(1, Some("a")), (2, Some("a"))])
    );
}

#[test]
fn a_change_of_a_bag_gives_the_sum_of_the_changed_rows() {
    let before = sum(&[(1, Some("a")), (1, Some("a")), (2, None)]);
    let delta = change(None, &[((1, Some("a")), -2), ((3, Some("c")), 3)]);
    let c = (3, Some("c"));
    assert_eq!(after(before, &delta), sum(&[(2, None), c, c, c]));
}

#[test]
fn a_change_of_a_keyed_view_sums_whole_rows() {
    // Key 1 is updated, key 2 deleted and key 3 new.
    let before = sum(&[(1, Some("a")), (2, Some("b"))]);
    let delta = change(
        Some(vec![0]),
        &[
            ((1, Some("a")), -1),
            ((1, Some("z")), 1),
            ((2, Some("b")), -1),
            ((3, Some("c")), 1),
        ],
    );
    let updated = sum(&[(1, Some("z")), (3, Some("c"))]);
    assert_eq!(after(before, &delta), updated);
    assert_ne!(updated, sum(&[(1, Some("a")), (3, Some("c"))]));
}

#[test]
fn deleting_a_row_that_was_not_there_shows() {
    // The table of a keyed view loses its row of key 1, the sum another row of that key.
    let delta = change(Some(vec![0]), &[((1, Some("old")), -1)]);
    let left = after(sum(&[(1, Some("a"))]), &delta);
    assert_eq!(left.rows(), 0);
    assert_ne!(left, RowSum::default());

    let below = after(RowSum::default(), &delta);
    assert_eq!(below.rows(), -1);
    assert_eq!(RowSum::parse(&below.to_string()), Some(below));
}

#[test]
fn an_empty_change_keeps_the_sum() {
    let before = sum(&[(1, Some("a"))]);
    let delta = MvDelta::new("mv", None, Vec::new()).unwrap();
    assert_eq!(after(before, &delta), before);
}

#[test]
fn a_column_of_another_type_is_an_error() {
    let other = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, true),
        Field::new("v", DataType::Utf8, true),
    ]));
    let summer = RowSummer::new(&other).unwrap();
    let mut sum = RowSum::default();
    assert!(summer.add(&mut sum, &batch(&[(1, None)])).is_err());
}

#[test]
fn a_sum_of_another_version_or_a_damaged_one_is_unknown() {
    let kept = sum(&[(1, Some("a"))]);
    let text = kept.to_string();
    assert_eq!(RowSum::parse(&text), Some(kept));
    let (_, rest) = text.split_once(':').unwrap();
    for bad in [
        format!("2:{rest}"),
        format!("{text}:0"),
        text[..text.len() - 1].to_owned(),
        text.replacen("1:1:", "1:x:", 1),
        String::new(),
    ] {
        assert_eq!(RowSum::parse(&bad), None, "{bad}");
    }
}

/// The hashed bytes are kept across builds. When this fails, for example after an upgrade of arrow-row, raise
/// [`VERSION`] and write the new sum here.
#[test]
fn the_hashed_bytes_are_those_of_version_1() {
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("i", Arc::new(Int32Array::from(vec![Some(-7), None]))),
        ("f", Arc::new(Float64Array::from(vec![-0.0, f64::NAN]))),
        (
            "s",
            Arc::new(StringArray::from(vec![
                Some("a string longer than one block of thirty-two bytes"),
                Some(""),
            ])),
        ),
        (
            "d",
            Arc::new(
                Decimal128Array::from(vec![Some(12_345), None])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ),
    ];
    let rows = RecordBatch::try_from_iter_with_nullable(
        columns
            .into_iter()
            .map(|(name, column)| (name, column, true)),
    )
    .unwrap();
    let mut sum = RowSum::default();
    RowSummer::new(&rows.schema())
        .unwrap()
        .add(&mut sum, &rows)
        .unwrap();
    assert_eq!(sum.to_string(), "1:2:eea00dfc0351b220a3947ab9e6649eff");
}
