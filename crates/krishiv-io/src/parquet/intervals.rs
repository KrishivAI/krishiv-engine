// SPDX-License-Identifier: Apache-2.0
//! ANSI intervals in Parquet, as Spark stores them (design P2-T001b §3): a
//! year-month interval is a plain `INT32`, a day-time interval a plain
//! `INT64`, and the Spark type survives only in the footer's row metadata
//! ([`ROW_METADATA_KEY`], which Spark writes for every file and reads first).
//!
//! The decoders still produce those integers, since arrow-rs takes no other
//! type for them. [`typed`] puts the footer's types on the file schema, and
//! [`as_intervals`] puts them on each decoded column.
//!
//! The footer also gives a nanosecond timestamp (`INT64 TIMESTAMP(NANOS)`,
//! Spark 4.3) its precision: a `timestamp_ntz(7)` column reads back as
//! `timestamp_ntz(7)`, not as the `(9)` the Parquet type alone gives.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    DurationMicrosecondType, Int32Type, Int64Type, IntervalYearMonthType, TimestampNanosecondType,
};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
};
use arrow_schema::{DataType, FieldRef, Fields, IntervalUnit, Schema, TimeUnit};
use krishiv_types::DataType as SparkType;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::KeyValue;
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor};

use crate::error::{FormatError, FormatResult};

/// The footer key of Spark's schema JSON.
pub(super) const ROW_METADATA_KEY: &str = "org.apache.spark.sql.parquet.row.metadata";

const YEAR_MONTH: DataType = DataType::Interval(IntervalUnit::YearMonth);
const DAY_TIME: DataType = DataType::Duration(TimeUnit::Microsecond);

/// The footer value for `schema` (`None`: a type with no Spark form, which
/// the engine's own schemas don't hold).
pub(super) fn row_metadata(schema: &Schema) -> Option<String> {
    SparkType::from_arrow(&DataType::Struct(schema.fields().clone()))
        .ok()
        .map(|t| t.json())
}

/// `fields` with the ANSI interval types the footer gives their integers.
/// Footer text that doesn't parse is ignored, as Spark ignores it, and a
/// footer type that doesn't suit the stored type leaves the column alone.
pub(super) fn typed(fields: Vec<FieldRef>, footer: Option<&Vec<KeyValue>>) -> Vec<FieldRef> {
    let Some(SparkType::Struct(spark)) = footer_schema(footer) else {
        return fields;
    };
    fields
        .into_iter()
        .map(
            |f| match spark.fields().iter().find(|s| s.name() == f.name()) {
                Some(s) => typed_field(&f, s.data_type()),
                None => f,
            },
        )
        .collect()
}

/// The footer's Spark schema, if it has one that parses (any release's
/// types, the nanosecond timestamps included: the reader decides what it
/// may read).
pub(super) fn footer_schema(footer: Option<&Vec<KeyValue>>) -> Option<SparkType> {
    footer
        .into_iter()
        .flatten()
        .find(|kv| kv.key == ROW_METADATA_KEY)
        .and_then(|kv| kv.value.as_deref())
        .and_then(|json| SparkType::from_json(json).ok())
}

fn typed_field(f: &FieldRef, spark: &SparkType) -> FieldRef {
    let retyped = |t: DataType| Arc::new(f.as_ref().clone().with_data_type(t));
    match (f.data_type(), spark) {
        (DataType::Int32 | &YEAR_MONTH, SparkType::YearMonthInterval { .. })
        | (DataType::Int64 | &DAY_TIME, SparkType::DayTimeInterval { .. }) => {
            let tagged = spark.to_arrow_field(f.name(), f.is_nullable());
            let mut metadata = f.metadata().clone();
            metadata.extend(tagged.metadata().clone());
            Arc::new(tagged.with_metadata(metadata))
        }
        (DataType::Timestamp(TimeUnit::Nanosecond, Some(_)), SparkType::TimestampNanos { .. })
        | (DataType::Timestamp(TimeUnit::Nanosecond, None), SparkType::TimestampNtzNanos { .. }) => {
            let tagged = spark.to_arrow_field(f.name(), f.is_nullable());
            let mut metadata = f.metadata().clone();
            metadata.extend(tagged.metadata().clone());
            Arc::new(f.as_ref().clone().with_metadata(metadata))
        }
        (DataType::Struct(children), SparkType::Struct(s)) => {
            let children: Fields = children
                .iter()
                .map(|c| match s.fields().iter().find(|x| x.name() == c.name()) {
                    Some(x) => typed_field(c, x.data_type()),
                    None => Arc::clone(c),
                })
                .collect();
            retyped(DataType::Struct(children))
        }
        (DataType::List(e), SparkType::Array(a)) => {
            retyped(DataType::List(typed_field(e, a.element_type())))
        }
        (DataType::LargeList(e), SparkType::Array(a)) => {
            retyped(DataType::LargeList(typed_field(e, a.element_type())))
        }
        (DataType::Map(entries, sorted), SparkType::Map(m)) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Arc::clone(f);
            };
            let (Some(k), Some(v)) = (kv.first(), kv.get(1)) else {
                return Arc::clone(f);
            };
            let kv: Fields = [typed_field(k, m.key_type()), typed_field(v, m.value_type())]
                .into_iter()
                .collect();
            let entries = Arc::new(
                entries
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(kv)),
            );
            retyped(DataType::Map(entries, *sorted))
        }
        _ => Arc::clone(f),
    }
}

/// Whether `t` is or holds an ANSI interval.
pub(super) fn holds_interval(t: &DataType) -> bool {
    match t {
        DataType::Struct(f) => f.iter().any(|c| holds_interval(c.data_type())),
        DataType::List(e) | DataType::LargeList(e) | DataType::Map(e, _) => {
            holds_interval(e.data_type())
        }
        t => *t == YEAR_MONTH || *t == DAY_TIME,
    }
}

/// `fields` with every `INT64 TIMESTAMP(NANOS)` leaf a `bigint`
/// (`spark.sql.legacy.parquet.nanosAsLong`), at any depth, as Spark's
/// `ParquetToSparkSchemaConverter` types each leaf; [`as_intervals`] retypes
/// the decoded nanoseconds. arrow-rs also decodes an `INT96` as nanoseconds,
/// so each nanosecond leaf is checked against its own Parquet column: the
/// Arrow leaves are the file's columns in the same depth-first order
/// ([`retype_leaves`]).
pub(super) fn nanos_as_long(fields: Vec<FieldRef>, descr: &SchemaDescriptor) -> Vec<FieldRef> {
    retype_leaves(&fields, descr, |t, column| match t {
        DataType::Timestamp(TimeUnit::Nanosecond, _)
            if column.physical_type() == PhysicalType::INT64 =>
        {
            Some(DataType::Int64)
        }
        _ => None,
    })
}

/// `fields` with each leaf type replaced by what `retype` returns for it and
/// its own Parquet column: the Arrow leaves of a root are its columns in the
/// same depth-first order. A root field the file lacks, or with another number
/// of leaves, stays as it is, and the others are retyped all the same.
pub(super) fn retype_leaves(
    fields: &[FieldRef],
    descr: &SchemaDescriptor,
    retype: impl Fn(&DataType, &ColumnDescriptor) -> Option<DataType>,
) -> Vec<FieldRef> {
    let roots = descr.root_schema().get_fields();
    let mut columns: Vec<Vec<&ColumnDescriptor>> = vec![Vec::new(); roots.len()];
    for (j, column) in descr.columns().iter().enumerate() {
        if let Some(root) = columns.get_mut(descr.get_column_root_idx(j)) {
            root.push(column);
        }
    }
    // The fields are in the file's order, which may have roots the Arrow schema leaves out.
    let mut next = 0;
    fields
        .iter()
        .map(|f| {
            let at = (next..roots.len()).find(|i| roots[*i].name() == f.name());
            let Some(at) = at else {
                return Arc::clone(f);
            };
            next = at + 1;
            if leaf_count(f.data_type()) != columns[at].len() {
                return Arc::clone(f);
            }
            retype_field(f, &mut columns[at].iter().copied(), &retype)
        })
        .collect()
}

/// The number of leaf columns of `t` (a struct of no fields has none).
fn leaf_count(t: &DataType) -> usize {
    match t {
        DataType::Struct(c) => c.iter().map(|f| leaf_count(f.data_type())).sum(),
        DataType::List(e)
        | DataType::LargeList(e)
        | DataType::FixedSizeList(e, _)
        | DataType::Map(e, _) => leaf_count(e.data_type()),
        _ => 1,
    }
}

/// `field` with its leaves retyped; `columns` gives the Parquet column of each
/// leaf, from the field's first on, and is advanced past the field.
fn retype_field<'a>(
    field: &FieldRef,
    columns: &mut dyn Iterator<Item = &'a ColumnDescriptor>,
    retype: &impl Fn(&DataType, &ColumnDescriptor) -> Option<DataType>,
) -> FieldRef {
    let mut child = |f: &FieldRef| retype_field(f, columns, retype);
    let dt = match field.data_type() {
        DataType::Struct(c) => DataType::Struct(c.iter().map(&mut child).collect()),
        DataType::List(e) => DataType::List(child(e)),
        DataType::LargeList(e) => DataType::LargeList(child(e)),
        DataType::FixedSizeList(e, n) => DataType::FixedSizeList(child(e), *n),
        DataType::Map(e, sorted) => DataType::Map(child(e), *sorted),
        t => match columns.next().and_then(|c| retype(t, c)) {
            Some(t) => t,
            None => return Arc::clone(field),
        },
    };
    if dt == *field.data_type() {
        return Arc::clone(field);
    }
    Arc::new(field.as_ref().clone().with_data_type(dt))
}

/// Whether `t` is or holds a nanosecond timestamp.
fn holds_nanos(t: &DataType) -> bool {
    match t {
        DataType::Struct(f) => f.iter().any(|c| holds_nanos(c.data_type())),
        DataType::List(e)
        | DataType::LargeList(e)
        | DataType::FixedSizeList(e, _)
        | DataType::Map(e, _) => holds_nanos(e.data_type()),
        t => matches!(t, DataType::Timestamp(TimeUnit::Nanosecond, _)),
    }
}

/// `a`, decoded as integers, as `target` types its intervals, at any depth;
/// and decoded nanosecond timestamps that `target` types `bigint`
/// ([`nanos_as_long`]).
pub(super) fn as_intervals(a: &ArrayRef, target: &DataType) -> FormatResult<ArrayRef> {
    let bad = |e: arrow_schema::ArrowError| FormatError::Corrupt(e.to_string());
    if a.data_type() == target || !(holds_interval(target) || holds_nanos(a.data_type())) {
        return Ok(Arc::clone(a));
    }
    Ok(match (a.data_type(), target) {
        (DataType::Timestamp(TimeUnit::Nanosecond, _), DataType::Int64) => Arc::new(
            a.as_primitive::<TimestampNanosecondType>()
                .reinterpret_cast::<Int64Type>(),
        ),
        (DataType::Int32, &YEAR_MONTH) => Arc::new(
            a.as_primitive::<Int32Type>()
                .reinterpret_cast::<IntervalYearMonthType>(),
        ),
        (DataType::Int64, &DAY_TIME) => Arc::new(
            a.as_primitive::<Int64Type>()
                .reinterpret_cast::<DurationMicrosecondType>(),
        ),
        (DataType::Struct(_), DataType::Struct(to)) => {
            let s = a.as_struct();
            let columns = s
                .columns()
                .iter()
                .zip(to.iter())
                .map(|(c, t)| as_intervals(c, t.data_type()))
                .collect::<FormatResult<Vec<_>>>()?;
            Arc::new(
                StructArray::try_new_with_length(to.clone(), columns, s.nulls().cloned(), s.len())
                    .map_err(bad)?,
            )
        }
        (DataType::List(_), DataType::List(to)) => {
            let l = a.as_list::<i32>();
            let values = as_intervals(l.values(), to.data_type())?;
            Arc::new(
                ListArray::try_new(
                    Arc::clone(to),
                    l.offsets().clone(),
                    values,
                    l.nulls().cloned(),
                )
                .map_err(bad)?,
            )
        }
        (DataType::LargeList(_), DataType::LargeList(to)) => {
            let l = a.as_list::<i64>();
            let values = as_intervals(l.values(), to.data_type())?;
            Arc::new(
                LargeListArray::try_new(
                    Arc::clone(to),
                    l.offsets().clone(),
                    values,
                    l.nulls().cloned(),
                )
                .map_err(bad)?,
            )
        }
        (DataType::FixedSizeList(..), DataType::FixedSizeList(to, n)) => {
            let l = a.as_fixed_size_list();
            let values = as_intervals(l.values(), to.data_type())?;
            Arc::new(
                FixedSizeListArray::try_new_with_length(
                    Arc::clone(to),
                    *n,
                    values,
                    l.nulls().cloned(),
                    l.len(),
                )
                .map_err(bad)?,
            )
        }
        (DataType::Map(_, sorted), DataType::Map(to, _)) => {
            let m = a.as_map();
            let entries: ArrayRef = Arc::new(m.entries().clone());
            let entries = as_intervals(&entries, to.data_type())?;
            Arc::new(
                MapArray::try_new(
                    Arc::clone(to),
                    m.offsets().clone(),
                    entries.as_struct().clone(),
                    m.nulls().cloned(),
                    *sorted,
                )
                .map_err(bad)?,
            )
        }
        _ => Arc::clone(a),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, FieldRef, Fields, TimeUnit};
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    use super::{holds_nanos, nanos_as_long};

    fn descr(message: &str) -> SchemaDescriptor {
        SchemaDescriptor::new(Arc::new(parse_message_type(message).unwrap()))
    }

    fn nanos() -> DataType {
        DataType::Timestamp(TimeUnit::Nanosecond, None)
    }

    fn field(name: &str, t: DataType) -> FieldRef {
        Arc::new(Field::new(name, t, true))
    }

    #[test]
    fn a_field_the_file_lacks_leaves_the_others_to_their_own_columns() {
        // `c` is no column of the file and `b` is an INT96: only `a`, an INT64, is retyped.
        let d = descr("message m { optional int64 a (TIMESTAMP(NANOS,false)); optional int96 b; }");
        let fields = vec![
            field("a", nanos()),
            field("b", nanos()),
            field("c", DataType::Int32),
        ];
        let got = nanos_as_long(fields, &d);
        assert_eq!(got[0].data_type(), &DataType::Int64);
        assert_eq!(got[1].data_type(), &nanos());
        assert_eq!(got[2].data_type(), &DataType::Int32);
    }

    #[test]
    fn nested_nanosecond_leaves_are_retyped_by_their_own_column() {
        let d = descr(
            "message m {
               optional group l (LIST) { repeated group list { optional int64 element (TIMESTAMP(NANOS,false)); } }
               optional group m (MAP) { repeated group key_value {
                 required int32 key; optional int96 value; } }
             }",
        );
        let entries = Fields::from(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", nanos(), true),
        ]);
        let map = DataType::Map(
            Arc::new(Field::new("key_value", DataType::Struct(entries), false)),
            false,
        );
        let list = DataType::LargeList(field("element", nanos()));
        assert!(holds_nanos(&list) && holds_nanos(&map));
        let got = nanos_as_long(vec![field("l", list), field("m", map)], &d);
        let DataType::LargeList(e) = got[0].data_type() else {
            panic!("{:?}", got[0].data_type())
        };
        assert_eq!(e.data_type(), &DataType::Int64);
        // The map's value is an INT96 column: it stays a timestamp.
        let DataType::Map(kv, _) = got[1].data_type() else {
            panic!("{:?}", got[1].data_type())
        };
        let DataType::Struct(kv) = kv.data_type() else {
            panic!("{:?}", kv.data_type())
        };
        assert_eq!(kv[1].data_type(), &nanos());
        assert!(!holds_nanos(&DataType::Int64));
    }

    /// A vector of structs has the columns of its structs: each leaf, and each column after it, is
    /// retyped by its own column, and the decoded values follow.
    #[test]
    fn the_leaves_of_a_fixed_size_list_are_its_own_columns() {
        use arrow_array::{
            Array, ArrayRef, FixedSizeListArray, Int32Array, Int64Array, StructArray,
            TimestampNanosecondArray,
        };

        let d = descr(
            "message m {
               optional group v (LIST) { repeated group list { optional group element {
                 optional int32 i; optional int64 t (TIMESTAMP(NANOS,false)); } } }
               optional int64 a (TIMESTAMP(NANOS,false));
             }",
        );
        let pair = Fields::from(vec![field("i", DataType::Int32), field("t", nanos())]);
        let item = field("element", DataType::Struct(pair.clone()));
        let vector = DataType::FixedSizeList(Arc::clone(&item), 2);
        assert!(holds_nanos(&vector));
        let got = nanos_as_long(vec![field("v", vector), field("a", nanos())], &d);
        assert_eq!(got[1].data_type(), &DataType::Int64);

        let ints: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
        let times: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![5, 6, 7, 8]));
        let pairs = StructArray::new(pair, vec![ints, times], None);
        let nulls = Some(vec![true, false].into());
        let a: ArrayRef = Arc::new(FixedSizeListArray::new(item, 2, Arc::new(pairs), nulls));
        let typed = super::as_intervals(&a, got[0].data_type()).unwrap();
        assert_eq!(typed.data_type(), got[0].data_type());
        assert!(typed.is_null(1));
        let values = typed.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        let values = values
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let want: ArrayRef = Arc::new(Int64Array::from(vec![5, 6, 7, 8]));
        assert_eq!(values.column(1).as_ref(), want.as_ref());
    }
}
