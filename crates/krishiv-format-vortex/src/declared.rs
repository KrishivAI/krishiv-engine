// SPDX-License-Identifier: Apache-2.0
//! Which declared types a file's columns read as: vortex-spark's rule (0.97.0 on Spark 4.2.0 and 4.3.0,
//! `tests/fixtures/vortex-spark-0.97.0/spark-*/declared.json`), narrower than the engine's own for Parquet.

use arrow_schema::{DataType, Field, Fields, Schema};
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_io::{FieldMapping, FormatError, FormatResult, ScanRequest, project_schema};
use krishiv_types::DataType as SparkType;

use crate::metadata::check_readable;
use crate::writer::same;

/// Refuses a read of a column as a type it does not have in `file`.
///
/// The same type reads, a decimal as one that holds it, `INT` and `DATE` as each other, and a timestamp as
/// the other timestamp type or as `BIGINT`. Integers and floats do not widen. Structs match by field name; a
/// column or field the file lacks is NULL.
///
/// # Errors
/// [`FormatError::Failed`], Spark's `FAILED_READ_FILE.NO_HINT`, naming the column and both types.
pub(crate) fn check_declared(file: &Schema, req: &ScanRequest) -> FormatResult<()> {
    let read = project_schema(&req.table_schema, &req.projection).map_err(FormatError::Other)?;
    let case_sensitive = matches!(
        req.mapping,
        FieldMapping::ByName {
            case_sensitive: true
        }
    );
    for column in read.fields() {
        if let Some(stored) = named(file.fields(), column.name(), case_sensitive) {
            check_readable(stored).map_err(FormatError::Failed)?;
            check(stored, column, column.name(), case_sensitive)?;
        }
    }
    Ok(())
}

fn named<'a>(fields: &'a Fields, name: &str, case_sensitive: bool) -> Option<&'a Field> {
    let found = fields.iter().find(|f| {
        f.name() == name || !case_sensitive && f.name().to_lowercase() == name.to_lowercase()
    });
    found.map(AsRef::as_ref)
}

fn check(stored: &Field, read: &Field, at: &str, case_sensitive: bool) -> FormatResult<()> {
    match (stored.data_type(), read.data_type()) {
        (DataType::Struct(stored), DataType::Struct(read)) => {
            for field in read {
                if let Some(stored) = named(stored, field.name(), case_sensitive) {
                    let at = format!("{at}.{}", field.name());
                    check(stored, field, &at, case_sensitive)?;
                }
            }
            Ok(())
        }
        (DataType::List(stored), DataType::List(read))
        | (DataType::LargeList(stored), DataType::LargeList(read)) => {
            check(stored, read, &format!("{at}.element"), case_sensitive)
        }
        (DataType::Map(stored, _), DataType::Map(read, _)) => {
            let (DataType::Struct(stored), DataType::Struct(read)) =
                (stored.data_type(), read.data_type())
            else {
                return Err(refused(stored, read, at));
            };
            for ((stored, read), part) in stored.iter().zip(read).zip(["key", "value"]) {
                check(stored, read, &format!("{at}.{part}"), case_sensitive)?;
            }
            Ok(())
        }
        _ => {
            let types = (
                SparkType::from_arrow_field(stored),
                SparkType::from_arrow_field(read),
            );
            match types {
                (Ok(a), Ok(b)) if reads_as(&a, &b) => Ok(()),
                _ => Err(refused(stored, read, at)),
            }
        }
    }
}

fn reads_as(stored: &SparkType, read: &SparkType) -> bool {
    use SparkType as T;
    match (stored, read) {
        (T::Integer, T::Date)
        | (T::Date, T::Integer)
        | (T::Timestamp | T::TimestampNtz, T::Timestamp | T::TimestampNtz | T::Long) => true,
        (T::Decimal(a), T::Decimal(b)) => {
            let digits = |p: u8, s: u8| i16::from(p) - i16::from(s);
            b.scale() >= a.scale()
                && digits(b.precision(), b.scale()) >= digits(a.precision(), a.scale())
        }
        _ => same(stored, read),
    }
}

fn refused(stored: &Field, read: &Field, at: &str) -> FormatError {
    let shown = |f: &Field| {
        SparkType::from_arrow_field(f)
            .map_or_else(|_| f.data_type().to_string(), |t| t.simple_string())
    };
    let feature = format!(
        "reading the column `{at}` of a Vortex file, stored as {}, as {}",
        shown(stored),
        shown(read)
    );
    FormatError::Failed(KrishivUnsupportedFeature { feature }.into())
}
