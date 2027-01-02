// SPDX-License-Identifier: Apache-2.0
//! Staged data files: what is read back is what the writer made.

use std::collections::HashMap;

use iceberg::spec::{
    FormatVersion, NestedField, PrimitiveLiteral, PrimitiveType, Schema, SortOrder,
    TableMetadataBuilder, Transform, Type, UnboundPartitionSpec,
};

use super::*;

/// A table partitioned by the identity of one column per type.
fn table(types: &[PrimitiveType]) -> TableMetadata {
    let mut fields = Vec::new();
    let mut spec = UnboundPartitionSpec::builder();
    for (id, ty) in (1..).zip(types) {
        let name = format!("c{id}");
        fields.push(NestedField::optional(id, &name, Type::Primitive(ty.clone())).into());
        spec = spec
            .add_partition_field(id, format!("p{id}"), Transform::Identity)
            .unwrap();
    }
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    TableMetadataBuilder::new(
        schema,
        spec.build(),
        SortOrder::unsorted_order(),
        "memory:///t".to_owned(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

fn file(partition: Vec<Option<PrimitiveLiteral>>) -> WrittenDataFile {
    let partition = partition.into_iter().map(|p| p.map(Literal::Primitive));
    WrittenDataFile {
        location: "memory:///t/data/a.parquet".to_owned(),
        size: 1234,
        rows: 7,
        metrics: FileMetrics {
            column_sizes: BTreeMap::from([(1, 40), (2, 55)]),
            value_counts: BTreeMap::from([(1, 7), (2, 7)]),
            null_counts: BTreeMap::from([(1, 0), (2, 3)]),
            nan_counts: BTreeMap::from([(2, 1)]),
            lower_bounds: BTreeMap::from([(1, vec![0, 255, 16]), (2, Vec::new())]),
            upper_bounds: BTreeMap::from([(1, vec![1])]),
        },
        partition: Struct::from_iter(partition),
        spec_id: 0,
        split_offsets: Some(vec![4, 900]),
        sort_order_id: Some(0),
        key_metadata: None,
    }
}

/// The file after a trip through JSON.
fn stored(file: WrittenDataFile) -> StagedFile {
    let staged = StagedFile::new(file).unwrap();
    let json = serde_json::to_string(&staged).unwrap();
    let read: StagedFile = serde_json::from_str(&json).unwrap();
    assert_eq!(read, staged);
    read
}

#[test]
fn a_file_comes_back_as_it_was_written() {
    use PrimitiveLiteral as L;
    use PrimitiveType as T;
    let decimal = T::Decimal {
        precision: 38,
        scale: 2,
    };
    let values = [
        (T::Boolean, vec![L::Boolean(true), L::Boolean(false)]),
        (T::Int, vec![L::Int(i32::MIN), L::Int(-1), L::Int(0)]),
        (T::Long, vec![L::Long(i64::MIN), L::Long(i64::MAX)]),
        (T::Date, vec![L::Int(-1), L::Int(20_000)]),
        (T::Timestamptz, vec![L::Long(-1), L::Long(1 << 50)]),
        (
            T::String,
            vec![L::String(String::new()), L::String("é/=%".to_owned())],
        ),
        (T::Binary, vec![L::Binary(vec![]), L::Binary(vec![0, 255])]),
        (T::Uuid, vec![L::UInt128(1), L::UInt128(u128::MAX)]),
        (
            decimal,
            vec![
                L::Int128(0),
                L::Int128(-1),
                L::Int128(127),
                L::Int128(128),
                L::Int128(-129),
                L::Int128(10_i128.pow(38) - 1),
            ],
        ),
    ];
    for (ty, literals) in values {
        let table = table(std::slice::from_ref(&ty));
        for literal in literals.into_iter().map(Some).chain([None]) {
            let written = file(vec![literal]);
            let back = stored(written.clone()).written(&table, 0, 0).unwrap();
            assert_eq!(back.partition, written.partition, "{ty}");
            assert_eq!(back.metrics, written.metrics);
            assert_eq!(back.location, written.location);
            assert_eq!((back.size, back.rows), (1234, 7));
            assert_eq!(back.spec_id, 0);
            assert_eq!(back.split_offsets, written.split_offsets);
            assert_eq!(back.sort_order_id, written.sort_order_id);
        }
    }
}

#[test]
fn a_null_and_an_empty_value_keep_their_places() {
    let table = table(&[
        PrimitiveType::String,
        PrimitiveType::Int,
        PrimitiveType::String,
    ]);
    let empty = PrimitiveLiteral::String(String::new());
    let written = file(vec![None, Some(PrimitiveLiteral::Int(3)), Some(empty)]);
    let staged = stored(written.clone());
    assert_eq!(staged.location(), "memory:///t/data/a.parquet");
    let back = staged.written(&table, 0, 0).unwrap();
    assert_eq!(back.partition, written.partition);
}

#[test]
fn an_unpartitioned_file_without_metrics_is_short() {
    let mut written = file(Vec::new());
    written.metrics = FileMetrics::default();
    written.split_offsets = None;
    written.sort_order_id = None;
    let staged = stored(written);
    let json = serde_json::to_string(&staged).unwrap();
    assert_eq!(
        json,
        r#"{"location":"memory:///t/data/a.parquet","size":1234,"rows":7}"#
    );
    let back = staged.written(&table(&[]), 0, 0).unwrap();
    assert_eq!(back.metrics, FileMetrics::default());
    assert_eq!((back.split_offsets, back.sort_order_id), (None, None));
}

#[test]
fn bytes_are_lower_case_hexadecimal() {
    let text = String::from(Hex(vec![0, 10, 0xaf, 255]));
    assert_eq!(text, "000aafff");
    for text in ["000aafff", "000AAFFF"] {
        let read = Hex::try_from(text.to_owned()).unwrap();
        assert_eq!(read, Hex(vec![0, 10, 0xaf, 255]));
    }
    for text in ["0", "abc", "0g", "+1", " 1", "é"] {
        let error = Hex::try_from(text.to_owned()).unwrap_err();
        assert!(error.starts_with("not hexadecimal bytes"), "{error}");
    }
}

#[test]
fn an_unknown_field_is_refused() {
    let json = r#"{"location":"a","size":1,"rows":1,"deletes":3}"#;
    let error = serde_json::from_str::<StagedFile>(json).unwrap_err();
    assert!(error.to_string().contains("deletes"), "{error}");
}

#[test]
fn a_schema_spec_or_value_that_does_not_fit_is_an_error() {
    let table = table(&[PrimitiveType::Int]);
    let staged = stored(file(vec![Some(PrimitiveLiteral::Int(3))]));
    let error = |staged: &StagedFile, schema, spec| {
        let error = staged.written(&table, schema, spec).unwrap_err();
        error.to_string()
    };
    let text = error(&staged, 9, 0);
    assert!(text.contains("the table has no schema 9"), "{text}");
    let text = error(&staged, 0, 9);
    assert!(text.contains("the table has no partition spec 9"), "{text}");
    let text = error(&stored(file(Vec::new())), 0, 0);
    assert!(
        text.contains("0 partition values for the 1 fields"),
        "{text}"
    );
    // Three bytes are no int.
    let mut short = staged;
    short.partition = vec![Some(Hex(vec![1, 2, 3]))];
    short.written(&table, 0, 0).unwrap_err();
}
