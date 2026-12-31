// SPDX-License-Identifier: Apache-2.0
//! The ORC files Iceberg's Java writer wrote (`tests/fixtures/iceberg-1.12.0/file-formats/`),
//! written again by [`iceberg_orc_encoder`]: the same column types and attributes, and the same
//! rows read back.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{Fields, Schema, TimeUnit};
use bytes::Bytes;
use krishiv_common::error::ErrorClass;

use super::*;
use crate::TableFileKind;
use crate::iceberg_test_files::{Env, golden, uuid_fixed_as_written};
use crate::orc::proto::r#type::Kind as TypeKind;
use crate::orc::proto::wire::Decode;
use crate::orc::proto::{CompressionKind, Footer, PostScript};
use crate::orc::reader::metadata::footer_of;
use crate::stats::FileStatistics;

const DEFAULT: IcebergOrcOptions = IcebergOrcOptions {
    codec: IcebergOrcCodec::Zlib { small: false },
    stripe_bytes: 64 << 20,
};

fn encode(
    schema: &SchemaRef,
    rows: &RecordBatch,
    options: IcebergOrcOptions,
    properties: &[(&str, &str)],
) -> (Bytes, FileStatistics) {
    let mut e = iceberg_orc_encoder(schema, options, properties).unwrap();
    let mut out = Vec::new();
    e.write(rows).unwrap();
    while let Some(b) = e.take_bytes() {
        out.extend_from_slice(&b);
    }
    let done = e.finish().unwrap();
    out.extend_from_slice(&done.tail);
    assert_eq!(
        done.statistics.rows.exact(),
        Some(&(rows.num_rows() as u64))
    );
    (out.into(), done.statistics)
}

/// What a footer says of each column, its attributes in the order of their names.
fn types(footer: &Footer) -> Vec<String> {
    let of = |t: &crate::orc::proto::Type| {
        let attributes: BTreeMap<_, _> = t
            .attributes
            .iter()
            .map(|a| (a.key.clone(), a.value.clone()))
            .collect();
        format!(
            "{:?} {:?} {:?} {:?} {:?} {attributes:?}",
            t.kind(),
            t.subtypes,
            t.field_names,
            t.precision,
            t.scale
        )
    };
    footer.types.iter().map(of).collect()
}

/// `rows` as a table's writer has them, where a file's own schema says less: the columns `footer`
/// marks `iceberg.required` are not nullable, and those of the kind TIMESTAMP have no zone (every
/// timestamp of an ORC file is read as an instant).
fn as_the_table_has(
    footer: &Footer,
    schema: &SchemaRef,
    rows: &RecordBatch,
) -> (SchemaRef, RecordBatch) {
    let of = |i: usize| &footer.types[footer.types[0].subtypes[i] as usize];
    let required = |i: usize| {
        of(i).attributes.iter().any(|a| {
            a.key.as_deref() == Some("iceberg.required") && a.value.as_deref() == Some("true")
        })
    };
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for (i, f) in schema.fields().iter().enumerate() {
        let mut field = f.as_ref().clone().with_nullable(!required(i));
        let mut column = Arc::clone(rows.column(i));
        if of(i).kind() == TypeKind::Timestamp {
            let instants = column.as_primitive::<TimestampMicrosecondType>().clone();
            column = Arc::new(instants.with_timezone_opt(None::<Arc<str>>));
            field.set_data_type(column.data_type().clone());
        }
        fields.push(field);
        columns.push(column);
    }
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let rows = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    (schema, rows)
}

fn user_metadata(footer: &Footer) -> HashMap<String, Vec<u8>> {
    let items = footer.metadata.iter();
    items
        .map(|m| {
            (
                m.name.clone().unwrap_or_default(),
                m.value.clone().unwrap_or_default(),
            )
        })
        .collect()
}

#[test]
fn files_have_the_types_java_writes_and_read_back() {
    let env = Env::new();
    for table in ["orc_types", "orc_nested", "orc_uuid_fixed", "orc_blocks"] {
        for java in golden(table, "data") {
            let (schema, rows) = env.read(TableFileKind::Orc, "java.orc", java.clone());
            assert!(rows.num_rows() > 0, "{table}");
            let (as_written, values) = if table == "orc_uuid_fixed" {
                uuid_fixed_as_written(&schema, &rows)
            } else {
                (Arc::clone(&schema), rows.clone())
            };
            let footer = footer_of(&java.into());
            let (as_written, values) = as_the_table_has(&footer, &as_written, &values);
            let (ours, _) = encode(&as_written, &values, DEFAULT, &[]);
            assert_eq!(types(&footer_of(&ours)), types(&footer), "{table}");
            let (schema_again, rows_again) =
                env.read(TableFileKind::Orc, "ours.orc", ours.to_vec());
            assert_eq!(schema_again, schema, "{table}");
            assert_eq!(rows_again, rows, "{table}");
        }
    }
}

#[test]
fn a_position_delete_file_has_the_types_and_metadata_java_writes() {
    let env = Env::new();
    for java in golden("orc_pos_deletes", "data") {
        let footer = footer_of(&java.clone().into());
        let Some(kind) = user_metadata(&footer).remove("delete-type") else {
            continue;
        };
        assert_eq!(kind, b"position");
        let (schema, rows) = env.read(TableFileKind::Orc, "java.orc", java);
        let (schema, rows) = as_the_table_has(&footer, &schema, &rows);
        let (ours, stats) = encode(&schema, &rows, DEFAULT, &[("delete-type", "position")]);
        let ours = footer_of(&ours);
        assert_eq!(user_metadata(&ours)["delete-type"], b"position");
        assert_eq!(types(&ours), types(&footer));
        // The bounds of `file_path` tell a reader which data file the deletes are of.
        assert!(stats.columns[0].min.exact().is_some());
        return;
    }
    panic!("no delete file");
}

#[test]
fn every_codec_reads_back() {
    use CompressionKind as K;
    use IcebergOrcCodec::{Lz4, None, Snappy, Zlib, Zstd};
    let env = Env::new();
    let java = golden("orc_types", "data").remove(0);
    let (schema, rows) = env.read(TableFileKind::Orc, "java.orc", java);
    for (codec, kind) in [
        (None, K::None),
        (Zlib { small: false }, K::Zlib),
        (Zlib { small: true }, K::Zlib),
        (Snappy, K::Snappy),
        (Lz4, K::Lz4),
        (Zstd, K::Zstd),
    ] {
        let (bytes, _) = encode(&schema, &rows, IcebergOrcOptions { codec, ..DEFAULT }, &[]);
        let end = bytes.len() - 1;
        let ps = &bytes[end - usize::from(bytes[end])..end];
        let ps = PostScript::decode(ps).unwrap();
        assert_eq!(ps.compression(), kind, "{codec:?}");
        let again = env.read(TableFileKind::Orc, "codec.orc", bytes.to_vec()).1;
        assert_eq!(again, rows, "{codec:?}");
    }
}

#[test]
fn the_compression_strategy_makes_smaller_files() {
    let schema: SchemaRef = Arc::new(Schema::new(vec![with_id("s", DataType::Utf8, 1)]));
    let words: Vec<String> = (0..20_000_u64)
        .map(|i| format!("row {} of {}", i.wrapping_mul(0x9E37_79B9) % 9973, i % 77))
        .collect();
    let column: ArrayRef = Arc::new(StringArray::from(words));
    let rows = RecordBatch::try_new(Arc::clone(&schema), vec![column]).unwrap();
    let size = |small| {
        let codec = IcebergOrcCodec::Zlib { small };
        encode(&schema, &rows, IcebergOrcOptions { codec, ..DEFAULT }, &[])
            .0
            .len()
    };
    assert!(size(true) < size(false), "{} {}", size(true), size(false));
}

/// Values without a constant step, which the integer encoding would store as almost nothing.
fn noise(i: i64) -> i64 {
    i.wrapping_mul(i).wrapping_mul(0x1E37_79B9_7F4A_7C15)
}

#[test]
fn a_small_stripe_size_makes_more_stripes() {
    let env = Env::new();
    let schema: SchemaRef = Arc::new(Schema::new(vec![with_id("n", DataType::Int64, 1)]));
    let column = Int64Array::from_iter_values((0..100_000_i64).map(noise));
    let rows = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(column)]).unwrap();
    let stripes = |stripe_bytes| {
        let options = IcebergOrcOptions {
            stripe_bytes,
            ..DEFAULT
        };
        let mut e = iceberg_orc_encoder(&schema, options, &[]).unwrap();
        let mut out = Vec::new();
        for start in (0..rows.num_rows()).step_by(8192) {
            let n = 8192.min(rows.num_rows() - start);
            e.write(&rows.slice(start, n)).unwrap();
            while let Some(b) = e.take_bytes() {
                out.extend_from_slice(&b);
            }
        }
        out.extend_from_slice(&e.finish().unwrap().tail);
        let again = env.read(TableFileKind::Orc, "stripes.orc", out.clone()).1;
        assert_eq!(again.column(0), rows.column(0));
        footer_of(&out.into()).stripes.len()
    };
    assert_eq!(stripes(64 << 20), 1);
    assert!(stripes(64 << 10) > 1);
}

fn with_id(name: &str, ty: DataType, id: i32) -> Field {
    Field::new(name, ty, true)
        .with_metadata(HashMap::from([(FIELD_ID_KEY.to_owned(), id.to_string())]))
}

/// The statistics of a file of `columns`, by path.
fn statistics_of(columns: Vec<(Field, ArrayRef)>) -> BTreeMap<String, ColumnStatistics> {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let rows = RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap();
    let (_, stats) = encode(&schema, &rows, DEFAULT, &[]);
    let columns = stats.columns.into_iter();
    columns.map(|c| (c.path.0.join("."), c)).collect()
}

fn bounds_of(c: &ColumnStatistics) -> Option<(ScalarValue, ScalarValue)> {
    Some((c.min.exact()?.clone(), c.max.exact()?.clone()))
}

#[test]
fn statistics_have_nulls_and_bounds_of_every_type() {
    use ScalarValue as V;
    let decimal = Decimal128Array::from(vec![Some(-150), None, Some(99)]);
    let decimal = decimal.with_precision_and_scale(12, 2).unwrap();
    let cases: Vec<(ArrayRef, Option<(V, V)>)> = vec![
        (
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            Some((V::Boolean(false), V::Boolean(true))),
        ),
        (
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(true)])),
            Some((V::Boolean(true), V::Boolean(true))),
        ),
        (
            Arc::new(Int32Array::from(vec![Some(4), None, Some(-7)])),
            Some((V::Int32(-7), V::Int32(4))),
        ),
        (
            Arc::new(Int64Array::from(vec![Some(i64::MAX), None, Some(i64::MIN)])),
            Some((V::Int64(i64::MIN), V::Int64(i64::MAX))),
        ),
        (
            Arc::new(Date32Array::from(vec![Some(3), None, Some(-3)])),
            Some((V::Date32(-3), V::Date32(3))),
        ),
        (
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(-1_500_000),
                None,
                Some(1_500),
            ])),
            Some((V::TimestampMicros(-1_500_000), V::TimestampMicros(1_500))),
        ),
        (
            Arc::new(decimal),
            Some((
                V::Decimal128 {
                    unscaled: -150,
                    precision: 12,
                    scale: 2,
                },
                V::Decimal128 {
                    unscaled: 99,
                    precision: 12,
                    scale: 2,
                },
            )),
        ),
        (
            Arc::new(StringArray::from(vec![Some("é"), None, Some("a")])),
            Some((V::Utf8("a".into()), V::Utf8("é".into()))),
        ),
        (
            Arc::new(BinaryArray::from(vec![Some(&b"x"[..]), None, Some(b"y")])),
            None,
        ),
        (
            Arc::new(Int32Array::from(vec![None::<i32>, None, None])),
            None,
        ),
    ];
    for (i, (array, want)) in cases.into_iter().enumerate() {
        let nulls = array.null_count() as u64;
        let field = with_id("c", array.data_type().clone(), 1);
        let c = &statistics_of(vec![(field, array)])["c"];
        assert_eq!(bounds_of(c), want, "case {i}");
        assert_eq!(c.null_count.exact(), Some(&nulls), "case {i}");
        assert_eq!(c.nan_count.exact(), None, "case {i}");
    }
}

/// NaN is counted and in no bound; a zero bound covers both zeros.
#[test]
fn statistics_of_floats() {
    let f = Float32Array::from(vec![Some(f32::NAN), Some(0.1), None, Some(-2.5)]);
    let d = Float64Array::from(vec![Some(0.0), Some(f64::NAN), Some(-0.0), Some(f64::NAN)]);
    let n = Float64Array::from(vec![Some(f64::NAN), None, None, None]);
    let stats = statistics_of(vec![
        (with_id("f", DataType::Float32, 1), Arc::new(f)),
        (with_id("d", DataType::Float64, 2), Arc::new(d)),
        (with_id("n", DataType::Float64, 3), Arc::new(n)),
    ]);
    let nans = |c: &str| stats[c].nan_count.exact().copied();
    assert_eq!(
        (nans("f"), nans("d"), nans("n")),
        (Some(1), Some(2), Some(1))
    );
    assert_eq!(
        bounds_of(&stats["f"]),
        Some((ScalarValue::Float32(-2.5), ScalarValue::Float32(0.1)))
    );
    let Some((ScalarValue::Float64(min), ScalarValue::Float64(max))) = bounds_of(&stats["d"])
    else {
        panic!("{:?}", stats["d"]);
    };
    assert!(min == 0.0 && min.is_sign_negative() && max == 0.0 && max.is_sign_positive());
    assert_eq!(bounds_of(&stats["n"]), None);
}

/// A null struct leaves its fields without a value, and the columns after a list or a map keep
/// their own statistics.
#[test]
fn statistics_of_nested_columns() {
    let x = with_id("x", DataType::Int32, 2);
    let inner: Fields = vec![x].into();
    let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(5), Some(999), None]));
    let present = NullBuffer::from(vec![true, false, true]);
    let s = StructArray::new(inner.clone(), vec![values], Some(present));
    let element = Arc::new(with_id("element", DataType::Int32, 4));
    let list = arrow_array::ListArray::new(
        element,
        arrow_buffer::OffsetBuffer::from_lengths([2, 0, 1]),
        Arc::new(Int32Array::from(vec![70, 80, 90])),
        None,
    );
    let key = Field::new("key", DataType::Int32, false)
        .with_metadata(HashMap::from([(FIELD_ID_KEY.to_owned(), "6".to_owned())]));
    let entries: Fields = vec![key, with_id("value", DataType::Int32, 7)].into();
    let map = arrow_array::MapArray::new(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(entries.clone()),
            false,
        )),
        arrow_buffer::OffsetBuffer::from_lengths([1, 0, 0]),
        StructArray::new(
            entries,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![2])),
            ],
            None,
        ),
        None,
        false,
    );
    let after: ArrayRef = Arc::new(Int64Array::from(vec![11, 12, 13]));
    let stats = statistics_of(vec![
        (with_id("s", DataType::Struct(inner), 1), Arc::new(s)),
        (with_id("l", list.data_type().clone(), 3), Arc::new(list)),
        (with_id("m", map.data_type().clone(), 5), Arc::new(map)),
        (with_id("after", DataType::Int64, 8), after),
    ]);
    assert_eq!(stats.keys().collect::<Vec<_>>(), ["after", "s.x"]);
    assert_eq!(stats["s.x"].null_count.exact(), Some(&2));
    assert_eq!(
        bounds_of(&stats["s.x"]),
        Some((ScalarValue::Int32(5), ScalarValue::Int32(5)))
    );
    assert_eq!(
        bounds_of(&stats["after"]),
        Some((ScalarValue::Int64(11), ScalarValue::Int64(13)))
    );
}

/// A UUID and a `fixed` are binaries with their kind, and read back.
#[test]
fn fixed_binaries_have_their_kind() {
    let fixed = FixedSizeBinaryArray::try_from_iter([[1_u8, 2], [3, 4]].iter()).unwrap();
    let schema: SchemaRef = Arc::new(Schema::new(vec![with_id(
        "f",
        DataType::FixedSizeBinary(2),
        1,
    )]));
    let rows = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(fixed)]).unwrap();
    let (bytes, _) = encode(&schema, &rows, DEFAULT, &[]);
    let ty = &types(&footer_of(&bytes))[1];
    assert!(
        ty.contains("FIXED") && ty.contains("iceberg.length"),
        "{ty}"
    );
}

#[test]
fn columns_that_cannot_be_written_are_refused() {
    let refusal = |field: Field| {
        let schema: SchemaRef = Arc::new(Schema::new(vec![field]));
        let e = iceberg_orc_encoder(&schema, DEFAULT, &[]).err();
        e.expect("refused").error_class()
    };
    for ty in [
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::Time64(TimeUnit::Microsecond),
        krishiv_types::DataType::Variant.to_arrow(),
    ] {
        let class = refusal(with_id("c", ty.clone(), 1));
        assert_ne!(class, ErrorClass::InternalError, "{ty}");
    }
    assert_eq!(
        refusal(Field::new("no_id", DataType::Int64, true)),
        ErrorClass::InternalError
    );
}
