// SPDX-License-Identifier: Apache-2.0
//! Per-file constant columns: typed values a table format keeps in its own
//! metadata, not (or not authoritatively) in the data files. Iceberg's
//! identity-partition values come from the manifest and win over the file's
//! column (FC S4); Delta keeps partition values out of the files (T021).
//!
//! A scan given [`FileConstants`] reads those columns from them, never from
//! the files, exactly as it reads Hive partition columns from the directories:
//! the values are carried with the file (keyed by its store and path), so a distributed
//! task's files find theirs however the splits were cut.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal32Array,
    Decimal128Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeBinaryArray, LargeStringArray, StringArray, StringViewArray, TimestampMicrosecondArray,
    new_null_array,
};
use arrow_schema::{DataType, Field, TimeUnit};
use krishiv_kernels::cast::{CastMode, CastOptions, FixedOffset, cast};
use object_store::path::Path;

use crate::StoreId;
use crate::error::{Result, internal};
use crate::request::ScalarValue;

/// The constant columns' values of each file, in the order of the scan's
/// constant columns (see the module docs).
#[derive(Debug, Clone, Default)]
pub struct FileConstants {
    by_file: HashMap<(StoreId, Path), Arc<[ScalarValue]>>,
    /// Of the files a filter sees other values of than a reader does.
    filtered_as: HashMap<(StoreId, Path), Arc<[ScalarValue]>>,
}

impl FileConstants {
    /// No file.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the values of the file at `path` in `store` (one per constant
    /// column). Two stores may hold the same path: the store is part of the key.
    pub fn insert(&mut self, store: StoreId, path: Path, values: Vec<ScalarValue>) {
        self.by_file.insert((store, path), values.into());
    }

    /// The values of the file at `path` in `store`.
    #[must_use]
    pub fn get(&self, store: &StoreId, path: &Path) -> Option<&[ScalarValue]> {
        self.by_file
            .get(&(store.clone(), path.clone()))
            .map(AsRef::as_ref)
    }

    /// Makes a filter on the constant columns decide by `values` whether it leaves the file at `path` in `store`
    /// out. The rows keep the values of [`Self::insert`]: Spark filters a Hive text table's default partition as
    /// NULL and shows its text.
    pub fn filter_as(&mut self, store: StoreId, path: Path, values: Vec<ScalarValue>) {
        self.filtered_as.insert((store, path), values.into());
    }

    /// The values a filter decides by: those of [`Self::filter_as`], else the file's own.
    #[must_use]
    pub fn filter_values(&self, store: &StoreId, path: &Path) -> Option<&[ScalarValue]> {
        if self.filtered_as.is_empty() {
            return self.get(store, path);
        }
        self.filtered_as
            .get(&(store.clone(), path.clone()))
            .map(AsRef::as_ref)
            .or_else(|| self.get(store, path))
    }

    /// How many files have values.
    #[must_use]
    pub fn len(&self) -> usize {
        self.by_file.len()
    }

    /// Whether no file has values.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_file.is_empty()
    }
}

/// Arrow field-metadata key of a field's canonical extension type name.
pub const ARROW_EXTENSION_KEY: &str = "ARROW:extension:name";

/// The [`ARROW_EXTENSION_KEY`] value of a UUID, stored as `FixedSizeBinary(16)`:
/// a Parquet file writes such a field with the `UUID` annotation.
pub const UUID_EXTENSION: &str = "arrow.uuid";

/// Arrow field-metadata key of a column's comment, on the schema of the files
/// a table writes: an Iceberg Avro file holds it as the field's `doc`.
pub const COLUMN_DOC_KEY: &str = "krishiv.doc";

/// Arrow field-metadata key of the value a file without the column reads as:
/// Iceberg's `initial-default` (format v3), as [`default_text`] writes it. It
/// is set on the table schema's fields, nested ones included, next to their
/// [`FIELD_ID_KEY`](crate::FIELD_ID_KEY). A field without it reads NULL.
pub const INITIAL_DEFAULT_KEY: &str = "krishiv.initial_default";

/// The [`INITIAL_DEFAULT_KEY`] text of `value`: a decimal's unscaled integer, a
/// date's days, a timestamp's microseconds, a binary's lowercase hex, any other
/// value as Rust prints it. The field's type says how it is read back. `None`
/// for [`ScalarValue::Null`], which is no default.
#[must_use]
pub fn default_text(value: &ScalarValue) -> Option<String> {
    use ScalarValue as S;
    Some(match value {
        S::Null => return None,
        S::Boolean(v) => v.to_string(),
        S::Int8(v) => v.to_string(),
        S::Int16(v) => v.to_string(),
        S::Int32(v) | S::Date32(v) => v.to_string(),
        S::Int64(v) | S::TimestampMicros(v) | S::TimestampNtzMicros(v) => v.to_string(),
        S::Float32(v) => v.to_string(),
        S::Float64(v) => v.to_string(),
        S::Decimal128 { unscaled, .. } => unscaled.to_string(),
        S::Utf8(v) => v.clone(),
        S::Binary(v) => v.iter().map(|b| format!("{b:02x}")).collect(),
    })
}

/// The value a file without `field` reads as: its [`INITIAL_DEFAULT_KEY`],
/// [`ScalarValue::Null`] when it has none.
///
/// # Errors
/// `INTERNAL_ERROR` for a text that is not a value of the field's type.
pub fn initial_default(field: &Field) -> Result<ScalarValue> {
    use ScalarValue as S;
    let Some(text) = field.metadata().get(INITIAL_DEFAULT_KEY) else {
        return Ok(S::Null);
    };
    let value = match field.data_type() {
        DataType::Boolean => text.parse().ok().map(S::Boolean),
        DataType::Int8 => text.parse().ok().map(S::Int8),
        DataType::Int16 => text.parse().ok().map(S::Int16),
        DataType::Int32 => text.parse().ok().map(S::Int32),
        DataType::Int64 => text.parse().ok().map(S::Int64),
        DataType::Float32 => text.parse().ok().map(S::Float32),
        DataType::Float64 => text.parse().ok().map(S::Float64),
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale) => {
            text.parse().ok().map(|unscaled| S::Decimal128 {
                unscaled,
                precision: *precision,
                scale: *scale,
            })
        }
        DataType::Date32 => text.parse().ok().map(S::Date32),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            text.parse().ok().map(S::TimestampMicros)
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            text.parse().ok().map(S::TimestampNtzMicros)
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(S::Utf8(text.clone())),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            unhex(text).map(S::Binary)
        }
        _ => None,
    };
    value.ok_or_else(|| {
        internal(format!(
            "the default {text:?} of the column {} is not a {}",
            field.name(),
            field.data_type()
        ))
    })
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let (pairs, rest) = text.as_bytes().as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    let digit = |b: u8| char::from(b).to_digit(16);
    pairs
        .iter()
        .map(|[hi, lo]| u8::try_from(digit(*hi)? * 16 + digit(*lo)?).ok())
        .collect()
}

/// A column of `rows` copies of `value` of `field`'s type (all null for
/// [`ScalarValue::Null`]). The value is built in its own type and cast
/// losslessly (a string to a string view, a decimal to a narrower decimal
/// storage of the same precision and scale, a timestamp to its zone label).
///
/// # Errors
/// `INTERNAL_ERROR` when the value does not convert to the type without loss.
pub fn scalar_column(field: &Field, value: &ScalarValue, rows: usize) -> Result<ArrayRef> {
    use ScalarValue as S;
    let target = field.data_type();
    let natural: ArrayRef = match value {
        S::Null => return Ok(new_null_array(target, rows)),
        S::Boolean(v) => Arc::new(BooleanArray::from(vec![*v; rows])),
        S::Int8(v) => Arc::new(Int8Array::from(vec![*v; rows])),
        S::Int16(v) => Arc::new(Int16Array::from(vec![*v; rows])),
        S::Int32(v) => Arc::new(Int32Array::from(vec![*v; rows])),
        S::Int64(v) => Arc::new(Int64Array::from(vec![*v; rows])),
        S::Float32(v) => Arc::new(Float32Array::from(vec![*v; rows])),
        S::Float64(v) => Arc::new(Float64Array::from(vec![*v; rows])),
        S::Decimal128 {
            unscaled,
            precision,
            scale,
        } if matches!(target, DataType::Decimal32(_, s) if s == scale) => {
            // The casts have no `Decimal32` target: build the column itself.
            let DataType::Decimal32(width, _) = target else {
                return Err(internal(format!("constant {value:?} is not a {target}")));
            };
            let narrow = i32::try_from(*unscaled)
                .map_err(|_| internal(format!("constant {value:?} is not a {target}")))?;
            let out = Decimal32Array::from(vec![narrow; rows])
                .with_precision_and_scale(*width, *scale)
                .and_then(|a| a.validate_decimal_precision(*width).map(|()| a))
                .map_err(|e| internal(format!("constant {value:?} of {precision}: {e}")))?;
            return Ok(Arc::new(out));
        }
        S::Decimal128 {
            unscaled,
            precision,
            scale,
        } => Arc::new(
            Decimal128Array::from(vec![*unscaled; rows])
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| internal(format!("constant {value:?}: {e}")))?,
        ),
        S::Utf8(v) => match target {
            DataType::Utf8View => Arc::new(StringViewArray::from(vec![v.as_str(); rows])),
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from(vec![v.as_str(); rows])),
            _ => Arc::new(StringArray::from(vec![v.as_str(); rows])),
        },
        S::Binary(v) => match target {
            DataType::BinaryView => Arc::new(BinaryViewArray::from(vec![v.as_slice(); rows])),
            DataType::LargeBinary => Arc::new(LargeBinaryArray::from(vec![v.as_slice(); rows])),
            _ => Arc::new(BinaryArray::from(vec![v.as_slice(); rows])),
        },
        S::Date32(v) => Arc::new(Date32Array::from(vec![*v; rows])),
        S::TimestampMicros(v) => {
            let zone = match target {
                DataType::Timestamp(TimeUnit::Microsecond, zone) => zone.clone(),
                _ => None,
            };
            Arc::new(TimestampMicrosecondArray::from(vec![*v; rows]).with_timezone_opt(zone))
        }
        S::TimestampNtzMicros(v) => Arc::new(TimestampMicrosecondArray::from(vec![*v; rows])),
    };
    if natural.data_type() == target {
        return Ok(natural);
    }
    let utc = FixedOffset(0);
    let opts = CastOptions {
        mode: CastMode::Ansi,
        time_zone: &utc,
    };
    let out = cast(&natural, target, &opts)
        .map_err(|e| internal(format!("constant {value:?} as {target}: {e}")))?;
    // The cast must be exact: a float with a fraction to an integer, or a
    // long past a double's 53 bits, would come back as another value. Every
    // row is the same value, so one row tells.
    let exact = || -> Result<bool> {
        if out.is_empty() {
            return Ok(true);
        }
        let back = cast(&out.slice(0, 1), natural.data_type(), &opts)
            .map_err(|e| internal(format!("constant {value:?} as {target}: {e}")))?;
        Ok(back.to_data() == natural.slice(0, 1).to_data())
    };
    if out.null_count() != 0 || !exact()? {
        return Err(internal(format!("constant {value:?} is not a {target}")));
    }
    Ok(out)
}

/// The value of `array` at `row`, the inverse of [`scalar_column`].
///
/// # Errors
/// `INTERNAL_ERROR` for a row outside the array and for a type that has no
/// [`ScalarValue`] (nested types, intervals, `TIME`, other timestamp units).
pub fn scalar_at(array: &dyn Array, row: usize) -> Result<ScalarValue> {
    use ScalarValue as S;
    use arrow_array::types as t;
    if row >= array.len() {
        return Err(internal(format!(
            "row {row} of a column of {} rows",
            array.len()
        )));
    }
    if array.is_null(row) {
        return Ok(S::Null);
    }
    let decimal = |unscaled: i128, precision: u8, scale: i8| S::Decimal128 {
        unscaled,
        precision,
        scale,
    };
    Ok(match array.data_type() {
        DataType::Null => S::Null,
        DataType::Boolean => S::Boolean(array.as_boolean().value(row)),
        DataType::Int8 => S::Int8(array.as_primitive::<t::Int8Type>().value(row)),
        DataType::Int16 => S::Int16(array.as_primitive::<t::Int16Type>().value(row)),
        DataType::Int32 => S::Int32(array.as_primitive::<t::Int32Type>().value(row)),
        DataType::Int64 => S::Int64(array.as_primitive::<t::Int64Type>().value(row)),
        DataType::Float32 => S::Float32(array.as_primitive::<t::Float32Type>().value(row)),
        DataType::Float64 => S::Float64(array.as_primitive::<t::Float64Type>().value(row)),
        DataType::Decimal64(p, s) => {
            let v = array.as_primitive::<t::Decimal64Type>().value(row);
            decimal(v.into(), *p, *s)
        }
        DataType::Decimal128(p, s) => {
            let v = array.as_primitive::<t::Decimal128Type>().value(row);
            decimal(v, *p, *s)
        }
        DataType::Utf8 => S::Utf8(array.as_string::<i32>().value(row).to_owned()),
        DataType::LargeUtf8 => S::Utf8(array.as_string::<i64>().value(row).to_owned()),
        DataType::Utf8View => S::Utf8(array.as_string_view().value(row).to_owned()),
        DataType::Binary => S::Binary(array.as_binary::<i32>().value(row).to_vec()),
        DataType::LargeBinary => S::Binary(array.as_binary::<i64>().value(row).to_vec()),
        DataType::BinaryView => S::Binary(array.as_binary_view().value(row).to_vec()),
        DataType::Date32 => S::Date32(array.as_primitive::<t::Date32Type>().value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let v = array
                .as_primitive::<t::TimestampMicrosecondType>()
                .value(row);
            match zone {
                Some(_) => S::TimestampMicros(v),
                None => S::TimestampNtzMicros(v),
            }
        }
        other => return Err(internal(format!("no constant of type {other}"))),
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Decimal64Type, Int64Type};

    use super::*;

    #[test]
    fn a_default_reads_back_as_written() {
        use ScalarValue as S;
        let decimal = S::Decimal128 {
            unscaled: -1420,
            precision: 9,
            scale: 2,
        };
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        for (dt, value) in [
            (DataType::Boolean, S::Boolean(false)),
            (DataType::Int8, S::Int8(-8)),
            (DataType::Int16, S::Int16(-16)),
            (DataType::Int32, S::Int32(i32::MIN)),
            (DataType::Int64, S::Int64(i64::MAX)),
            (DataType::Float32, S::Float32(f32::MIN_POSITIVE)),
            (DataType::Float64, S::Float64(f64::NEG_INFINITY)),
            (DataType::Float64, S::Float64(0.1)),
            (DataType::Decimal128(9, 2), decimal.clone()),
            (DataType::Decimal32(9, 2), decimal),
            (DataType::Date32, S::Date32(-1)),
            (utc, S::TimestampMicros(-1)),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                S::TimestampNtzMicros(7),
            ),
            (DataType::Utf8, S::Utf8(String::new())),
            (DataType::Utf8View, S::Utf8("it's é".to_owned())),
            (DataType::Binary, S::Binary(vec![0, 1, 0xfe, 0xff])),
            (DataType::BinaryView, S::Binary(Vec::new())),
        ] {
            let text = default_text(&value).unwrap();
            let field =
                Field::new("c", dt, true).with_metadata([(INITIAL_DEFAULT_KEY.to_owned(), text)]);
            assert_eq!(initial_default(&field).unwrap(), value);
            let column = scalar_column(&field, &value, 2).unwrap();
            assert_eq!(column.data_type(), field.data_type());
            assert_eq!((column.len(), column.null_count()), (2, 0));
        }
        assert_eq!(default_text(&S::Null), None);
        let none = Field::new("c", DataType::Int32, true);
        assert_eq!(initial_default(&none).unwrap(), S::Null);
    }

    #[test]
    fn a_default_of_another_type_is_an_error() {
        for (dt, text) in [
            (DataType::Int32, "x"),
            (DataType::Int8, "300"),
            (DataType::Binary, "abc"),
            (DataType::Binary, "zz"),
            (DataType::Null, ""),
        ] {
            let field = Field::new("c", dt, true)
                .with_metadata([(INITIAL_DEFAULT_KEY.to_owned(), text.to_owned())]);
            let e = initial_default(&field).unwrap_err().to_string();
            assert!(e.contains("the default") && e.contains("column c"), "{e}");
        }
    }

    #[test]
    fn constants_are_keyed_by_store_and_path() {
        let (a, b) = (StoreId::new("s3://a"), StoreId::new("s3://b"));
        let x = || Path::from("t/x.parquet");
        let mut c = FileConstants::new();
        assert!(c.is_empty());
        c.insert(a.clone(), x(), vec![ScalarValue::Int32(7)]);
        // The same path in another store is another file.
        c.insert(b.clone(), x(), vec![ScalarValue::Int32(9)]);
        c.insert(
            a.clone(),
            Path::from("t/y.parquet"),
            vec![ScalarValue::Null],
        );
        assert_eq!(c.len(), 3);
        c.filter_as(a.clone(), x(), vec![ScalarValue::Null]);
        assert!(matches!(c.get(&a, &x()), Some([ScalarValue::Int32(7)])));
        assert!(matches!(
            c.filter_values(&a, &x()),
            Some([ScalarValue::Null])
        ));
        assert!(matches!(
            c.filter_values(&b, &x()),
            Some([ScalarValue::Int32(9)])
        ));
        assert!(matches!(c.get(&a, &x()), Some([ScalarValue::Int32(7)])));
        assert!(matches!(c.get(&b, &x()), Some([ScalarValue::Int32(9)])));
        assert!(c.get(&a, &Path::from("t/z.parquet")).is_none());
        assert!(c.get(&StoreId::new("s3://c"), &x()).is_none());
    }

    #[test]
    fn scalar_columns_take_the_field_type() {
        let col = |dt: DataType, v: ScalarValue| {
            scalar_column(&Field::new("c", dt, true), &v, 3).unwrap_or_else(|e| panic!("{e}"))
        };
        let a = col(DataType::Int64, ScalarValue::Int64(7));
        assert_eq!(a.as_primitive::<Int64Type>().values().as_ref(), [7, 7, 7]);
        let a = col(DataType::Utf8View, ScalarValue::Utf8("x".to_owned()));
        assert_eq!(a.data_type(), &DataType::Utf8View);
        assert_eq!(a.as_string_view().value(2), "x");
        let a = col(
            DataType::Decimal64(15, 2),
            ScalarValue::Decimal128 {
                unscaled: 1234,
                precision: 15,
                scale: 2,
            },
        );
        assert_eq!(a.as_primitive::<Decimal64Type>().value(0), 1234);
        let tz = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let a = col(tz.clone(), ScalarValue::TimestampMicros(5));
        assert_eq!(a.data_type(), &tz);
        let a = col(DataType::Date32, ScalarValue::Null);
        assert_eq!((a.len(), a.null_count()), (3, 3));
        // A value the type cannot hold is an error, not a null.
        let e = scalar_column(
            &Field::new("c", DataType::Int8, true),
            &ScalarValue::Int64(1000),
            1,
        );
        assert!(e.is_err());
        // Nor is a value the cast would round.
        let lossy = |dt: DataType, v: ScalarValue| {
            scalar_column(&Field::new("c", dt, true), &v, 2).is_err()
        };
        assert!(lossy(DataType::Int64, ScalarValue::Float64(1.5)));
        assert!(lossy(DataType::Float64, ScalarValue::Int64((1 << 53) + 1)));
        assert!(!lossy(DataType::Int64, ScalarValue::Float64(2.0)));
        assert!(!lossy(DataType::Float64, ScalarValue::Int64(1 << 53)));
    }

    /// Every scalar kind builds its column, strings and binaries in the view,
    /// large or plain form the field asks for.
    #[test]
    fn scalar_columns_of_every_kind() {
        let col = |dt: DataType, v: ScalarValue| {
            let a = scalar_column(&Field::new("c", dt.clone(), true), &v, 2)
                .unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(
                (a.data_type(), a.len(), a.null_count()),
                (&dt, 2, 0),
                "{v:?}"
            );
            a
        };
        assert!(
            col(DataType::Boolean, ScalarValue::Boolean(true))
                .as_boolean()
                .value(1)
        );
        col(DataType::Int8, ScalarValue::Int8(-1));
        col(DataType::Int16, ScalarValue::Int16(300));
        col(DataType::Float32, ScalarValue::Float32(1.5));
        col(DataType::Float64, ScalarValue::Float64(-2.5));
        col(DataType::Date32, ScalarValue::Date32(17_486));
        // A narrower field takes the value by a lossless cast.
        col(DataType::Int32, ScalarValue::Int16(7));
        let s = || ScalarValue::Utf8("x".to_owned());
        assert_eq!(col(DataType::Utf8, s()).as_string::<i32>().value(1), "x");
        assert_eq!(
            col(DataType::LargeUtf8, s()).as_string::<i64>().value(0),
            "x"
        );
        let b = || ScalarValue::Binary(vec![1, 2]);
        assert_eq!(
            col(DataType::Binary, b()).as_binary::<i32>().value(1),
            [1, 2]
        );
        assert_eq!(
            col(DataType::LargeBinary, b()).as_binary::<i64>().value(0),
            [1, 2]
        );
        assert_eq!(
            col(DataType::BinaryView, b()).as_binary_view().value(1),
            [1, 2]
        );
    }

    #[test]
    fn scalar_at_reads_back_what_scalar_column_writes() {
        use ScalarValue as S;
        let decimal = S::Decimal128 {
            unscaled: -1234,
            precision: 9,
            scale: 2,
        };
        for (dt, v) in [
            (DataType::Boolean, S::Boolean(true)),
            (DataType::Int8, S::Int8(-7)),
            (DataType::Int16, S::Int16(300)),
            (DataType::Int32, S::Int32(i32::MIN)),
            (DataType::Int64, S::Int64(i64::MAX)),
            (DataType::Float32, S::Float32(1.5)),
            (DataType::Float64, S::Float64(-0.25)),
            (DataType::Decimal64(9, 2), decimal.clone()),
            (DataType::Decimal128(9, 2), decimal),
            (DataType::Utf8, S::Utf8("é".into())),
            (DataType::LargeUtf8, S::Utf8(String::new())),
            (
                DataType::Utf8View,
                S::Utf8("longer than twelve bytes".into()),
            ),
            (DataType::Binary, S::Binary(vec![0, 255])),
            (DataType::Date32, S::Date32(-1)),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                S::TimestampNtzMicros(5),
            ),
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                S::TimestampMicros(5),
            ),
        ] {
            let field = Field::new("c", dt.clone(), true);
            let column = scalar_column(&field, &v, 2).unwrap_or_else(|e| panic!("{dt}: {e}"));
            let back = scalar_at(&column, 1).unwrap_or_else(|e| panic!("{dt}: {e}"));
            assert_eq!(format!("{back:?}"), format!("{v:?}"), "{dt}");
            let null = scalar_column(&field, &S::Null, 1).unwrap_or_else(|e| panic!("{dt}: {e}"));
            assert!(matches!(scalar_at(&null, 0), Ok(S::Null)), "{dt}");
        }
    }

    #[test]
    fn scalar_at_refuses_a_missing_row_and_a_type_without_a_scalar() {
        let one = arrow_array::Int32Array::from(vec![1]);
        assert!(scalar_at(&one, 1).is_err());
        let seconds = arrow_array::TimestampSecondArray::from(vec![1]);
        let e = scalar_at(&seconds, 0).unwrap_err().to_string();
        assert!(e.contains("no constant of type"), "{e}");
    }
}
