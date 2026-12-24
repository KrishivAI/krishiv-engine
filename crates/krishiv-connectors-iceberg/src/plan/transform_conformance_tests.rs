// SPDX-License-Identifier: Apache-2.0
//! Apache Iceberg's own partition transform cases
//! (`tests/fixtures/iceberg-verification/table-spec/partition-transforms/`):
//! the partition value a write computes for each source value.

#![expect(
    clippy::unwrap_in_result,
    clippy::cast_possible_truncation,
    reason = "test code; the f32 cases are stored as JSON doubles"
)]

use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types as at;
use arrow_array::{Array, StringArray};
use arrow_schema::{DataType as A, TimeUnit};
use krishiv_io::ScalarValue;
use serde_json::Value;

use super::transform::partition_value;
use super::types::{IcebergType, Transform};

/// `None` for a type Krishiv has no values of (Spark refuses `time` and the
/// nanosecond timestamps; `unknown` and the geo types have no transform value).
fn source_type(s: &str) -> Option<IcebergType> {
    use IcebergType as T;
    Some(match s {
        "boolean" => T::Boolean,
        "int" => T::Int,
        "long" => T::Long,
        "float" => T::Float,
        "double" => T::Double,
        "date" => T::Date,
        "timestamp" => T::Timestamp,
        "timestamptz" => T::Timestamptz,
        "string" => T::String,
        "uuid" => T::Uuid,
        "binary" => T::Binary,
        "fixed[4]" => T::Fixed(4),
        "decimal(9, 2)" => T::Decimal {
            precision: 9,
            scale: 2,
        },
        "decimal(10, 3)" => T::Decimal {
            precision: 10,
            scale: 3,
        },
        _ => return None,
    })
}

fn transform(s: &str) -> Transform {
    let (name, n) = match s.split_once('[') {
        Some((name, n)) => (name, n.trim_end_matches(']').parse().unwrap()),
        None => (s, 0),
    };
    match name {
        "identity" => Transform::Identity,
        "bucket" => Transform::Bucket(n),
        "truncate" => Transform::Truncate(n),
        "year" => Transform::Year,
        "month" => Transform::Month,
        "day" => Transform::Day,
        "hour" => Transform::Hour,
        "void" => Transform::Void,
        other => panic!("transform {other}"),
    }
}

/// `text` cast as Arrow casts a string: dates and timestamps with offsets.
fn cast(text: &str, to: &A) -> arrow_array::ArrayRef {
    arrow_cast::cast(&StringArray::from(vec![text]), to).unwrap()
}

/// The fixtures' JSON encoding of one value of `t`.
fn scalar(t: &IcebergType, v: &Value) -> Option<ScalarValue> {
    use IcebergType as T;
    use ScalarValue as S;
    if v.is_null() {
        return None;
    }
    let text = || v.as_str().unwrap();
    let bytes = || {
        let t = text();
        (0..t.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&t[i..i + 2], 16).unwrap())
            .collect::<Vec<u8>>()
    };
    // `int` values are numbers; `long` values may be strings.
    let integer = || {
        v.as_i64()
            .unwrap_or_else(|| v.as_str().unwrap().parse().unwrap())
    };
    Some(match t {
        T::Boolean => S::Boolean(v.as_bool().unwrap()),
        T::Int => S::Int32(i32::try_from(integer()).unwrap()),
        T::Long => S::Int64(integer()),
        T::Float => S::Float32(v.as_f64().unwrap() as f32),
        T::Double => S::Float64(v.as_f64().unwrap()),
        T::Date => S::Date32(
            cast(text(), &A::Date32)
                .as_primitive::<at::Date32Type>()
                .value(0),
        ),
        T::Timestamp | T::Timestamptz => {
            let zone = matches!(t, T::Timestamptz).then(|| "+00:00".into());
            let array = cast(text(), &A::Timestamp(TimeUnit::Microsecond, zone));
            assert_eq!(array.null_count(), 0, "{v}");
            S::TimestampMicros(
                array
                    .as_primitive::<at::TimestampMicrosecondType>()
                    .value(0),
            )
        }
        T::String | T::Uuid => S::Utf8(text().to_owned()),
        T::Binary | T::Fixed(_) => S::Binary(bytes()),
        T::Decimal { precision, scale } => S::Decimal128 {
            unscaled: text().replace('.', "").parse().unwrap(),
            precision: *precision,
            scale: i8::try_from(*scale).unwrap(),
        },
        other => panic!("no values of {other:?}"),
    })
}

#[test]
fn every_partition_transform_case_gives_its_expected_values() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-verification/table-spec/partition-transforms");
    let mut differences = Vec::new();
    let (mut checked, mut skipped) = (0, Vec::new());
    for name in [
        "bucket", "day", "hour", "identity", "month", "truncate", "void", "year",
    ] {
        let file = std::fs::read(root.join(name).join("cases.json")).unwrap();
        let document: Value = serde_json::from_slice(&file).unwrap();
        for case in document["cases"].as_array().unwrap() {
            let id = case["id"].as_str().unwrap();
            let values = case["input"]["values"].as_array().unwrap();
            let expected = case["decoded"]["values"].as_array().unwrap();
            assert_eq!(values.len(), expected.len(), "{id}");
            let transform = transform(case["input"]["transform"].as_str().unwrap());
            if transform == Transform::Void {
                // Null for every value of every type.
                assert!(expected.iter().all(Value::is_null), "{id}");
                assert_eq!(
                    partition_value(transform, &IcebergType::Int, Some(&ScalarValue::Int32(1)))
                        .unwrap(),
                    None
                );
                checked += 1;
                continue;
            }
            let Some(source) = source_type(case["input"]["source_type"].as_str().unwrap()) else {
                skipped.push(id.to_owned());
                continue;
            };
            let result = match case["decoded"]["result_types"][0].as_str().unwrap() {
                "int" => IcebergType::Int,
                other => source_type(other).unwrap(),
            };
            for (value, expected) in values.iter().zip(expected) {
                let input = scalar(&source, value);
                let actual = partition_value(transform, &source, input.as_ref()).unwrap();
                let expected = scalar(&result, expected);
                if actual != expected {
                    differences.push(format!("{id}: {value} gave {actual:?}, not {expected:?}"));
                }
            }
            checked += 1;
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
    assert!(
        skipped.iter().all(|id| id.contains("time-")
            || id.ends_with("-time")
            || id.contains("-ns")
            || id.ends_with("-unknown")),
        "{skipped:?}"
    );
    assert_eq!((checked, skipped.len()), (60, 15), "{skipped:?}");
}
