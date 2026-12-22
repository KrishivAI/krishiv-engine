// SPDX-License-Identifier: Apache-2.0
//! Tests of the approx_top_k accumulators against Spark 4.2.0's bytes and results
//! (`tests/spark-golden/functions/approx_top_k/fixture.json`).

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, StringArray};
use arrow_schema::{DataType, Field};

use super::*;

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02X}")).collect()
}

fn state_type(item: DataType) -> DataType {
    DataType::Struct(Fields::from(vec![
        Field::new("sketch", DataType::Binary, false),
        Field::new("maxItemsTracked", DataType::Int32, false),
        Field::new("itemDataType", item, true),
        Field::new("itemDataTypeDDL", DataType::Utf8, false),
    ]))
}

/// The accumulate of one group's strings, as `approx_top_k_accumulate(c, 10)` per `g`.
fn accumulate(rows: &[Option<&str>]) -> Result<ArrayRef> {
    let mut acc = ApproxTopKAcc::new(TopKOp::Accumulate { max: 10 }, &DataType::Utf8)?;
    acc.resize(1);
    let col: ArrayRef = Arc::new(StringArray::from(rows.to_vec()));
    acc.update(&vec![0; rows.len()], &col, |_| true)?;
    acc.evaluate(&[0], &state_type(DataType::Utf8))
}

#[test]
fn combine_with_a_size_gives_sparks_bytes() -> Result<()> {
    let a = accumulate(&[Some("a"), Some("a"), Some("b")])?;
    let b = accumulate(&[Some("b"), Some("b"), Some("c"), None])?;
    // Each state's sketch is the raw buffer serialized, read back and merged into a fresh one, as Spark's final
    // aggregate reads its partial, so items that collide can trade places before the combine sees them.
    let states = arrow_select::concat::concat(&[a.as_ref(), b.as_ref()])
        .map_err(|e| internal(e.to_string()))?;
    let mut acc = ApproxTopKAcc::new(TopKOp::Combine { max: Some(20) }, &DataType::Utf8)?;
    acc.resize(1);
    acc.update(&[0, 0], &states, |_| true)?;
    let out = acc.evaluate(&[0], &state_type(DataType::Utf8))?;
    let s = out.as_struct();
    let sketch = s
        .column(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .map(|b| hex(b.value(0)));
    assert_eq!(
        sketch.as_deref(),
        Some(
            "04010A05030000000300000000000000060000000000000000000000000000000100000000000000030000000000000002000000000000000100000063010000006201000000610000000000000001"
        )
    );
    assert_eq!(
        s.column(1)
            .as_primitive::<arrow_array::types::Int32Type>()
            .value(0),
        20
    );
    Ok(())
}

#[test]
fn combine_without_a_size_refuses_two_sizes() -> Result<()> {
    let mut acc = ApproxTopKAcc::new(TopKOp::Combine { max: None }, &DataType::Int32)?;
    acc.resize(1);
    let state = |max: i32| -> Result<ArrayRef> {
        let mut a = ApproxTopKAcc::new(TopKOp::Accumulate { max }, &DataType::Int32)?;
        a.resize(1);
        a.evaluate(&[0], &state_type(DataType::Int32))
    };
    let (a, b) = (state(10)?, state(20)?);
    acc.update(&[0], &a, |_| true)?;
    let e = acc.update(&[0], &b, |_| true).err().map(|e| e.to_string());
    assert!(e.is_some_and(|e| e.contains("APPROX_TOP_K_SKETCH_SIZE_NOT_MATCH")));
    Ok(())
}

#[test]
fn combine_refuses_a_state_of_another_item_type() -> Result<()> {
    // A state whose item type is not the combine's (a UNION of sketches of two types) is refused, as Spark refuses
    // to merge sketches of two item types.
    let mut acc = ApproxTopKAcc::new(TopKOp::Combine { max: None }, &DataType::Int32)?;
    acc.resize(1);
    let strings = accumulate(&[Some("a")])?;
    let e = acc
        .update(&[0], &strings, |_| true)
        .err()
        .map(|e| e.to_string());
    assert!(
        e.as_deref()
            .is_some_and(|e| e.contains("APPROX_TOP_K_SKETCH_TYPE_NOT_MATCH")),
        "{e:?}"
    );
    Ok(())
}

#[test]
fn combine_state_round_trips() -> Result<()> {
    let bytes = join_combine(10, "item INT NOT NULL", &[1, 2, 3]);
    let (max, ddl, rest) = split_combine(&bytes)?;
    assert_eq!(
        (max, ddl.as_str(), rest),
        (10, "item INT NOT NULL", &[1_u8, 2, 3][..])
    );
    assert!(split_combine(&[0, 0, 0, 1, 0, 0, 0, 9]).is_err());
    assert_eq!(ddl_sql_type("item string not null"), "\"STRING\"");
    Ok(())
}

/// Fable P3 (I2 @9b2b3b618): the map a state's header asks for is charged at the item type's slot size, so a
/// decimal map (a 16-byte value and its precision and scale a slot) is charged more than a string one.
#[test]
fn the_decoded_map_is_charged_at_the_item_types_slot_size() -> Result<()> {
    let mut header = vec![4_u8, 1, 10, 21, 21, 0, 0, 0];
    header.resize(48, 0);
    let states: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(&header[..8]),
        Some(&header[..]),
    ]));
    let charged = |item: &DataType| -> Result<usize> {
        let acc = ApproxTopKAcc::new(TopKOp::Agg { k: 2, max: 10 }, item)?;
        Ok(acc.largest_decoded(&states, true))
    };
    let string = charged(&DataType::Utf8)?;
    let decimal = charged(&DataType::Decimal128(10, 2))?;
    assert_eq!(string, 34 << 21);
    assert_eq!(
        decimal,
        (std::mem::size_of::<Option<SparkDecimal>>() + 10) << 21
    );
    assert!(decimal > string, "{decimal} > {string}");
    Ok(())
}
