// SPDX-License-Identifier: Apache-2.0
//! The typed values of partitions whose texts a catalog keeps (the Hive metastore, AWS Glue).
//!
//! Spark reads each text as its column's declared type with the session's cast, so ` 9` is the int
//! 9, and a text that is no int fails under ANSI and is NULL without it. In a Parquet or ORC table the
//! text `__HIVE_DEFAULT_PARTITION__` is NULL for every type; in a Hive text table it is text like any
//! other ([`text_partition_values`]). The results are recorded in
//! `tests/fixtures/spark-4.2.0/hive-partitions` and `hive-text-partitions.json`; a type they do not
//! cover is refused by name (design `0.4-hive-tables.md`).

use arrow_array::StringArray;
use krishiv_common::config::{ANSI_ENABLED, Config, ConfigValue, SESSION_TIME_ZONE};
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_io::partition::DEFAULT_PARTITION;
use krishiv_io::{ScalarValue, scalar_at};
use krishiv_kernels::cast::{CastMode, CastOptions, FixedOffset, cast};
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;

/// The values of `columns` for each partition of `partitions`, whose texts are in the order of
/// `columns`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a column of another type than the ones Spark's results are
/// recorded for, the cast's error (`CAST_INVALID_INPUT`, ...) for a text that is no value of its
/// type under ANSI, and `INTERNAL_ERROR` when a partition has another number of texts than there
/// are columns.
pub fn typed_partition_values(
    columns: &[TableColumn],
    partitions: &[&[String]],
    config: &Config,
) -> Result<Vec<Vec<ScalarValue>>, KrishivError> {
    check(columns, partitions)?;
    typed(columns, partitions, config, Some(DEFAULT_PARTITION))
}

/// The values of one partition of a Hive text table.
#[derive(Debug, Clone, PartialEq)]
pub struct TextPartitionValues {
    /// One per partition column; NULL for a text that `error` is about.
    pub values: Vec<ScalarValue>,
    /// Why the partition's rows cannot be read. Spark casts a partition's texts when it reads its files, so
    /// one that a filter leaves out fails no query.
    pub error: Option<KrishivError>,
}

/// As [`typed_partition_values`] for a Hive text table, where Spark casts `__HIVE_DEFAULT_PARTITION__` like any
/// other text, and only for the partitions it reads.
///
/// # Errors
/// Those of [`typed_partition_values`], but a text that is no value of its type is in its partition's
/// [`TextPartitionValues::error`].
pub fn text_partition_values(
    columns: &[TableColumn],
    partitions: &[&[String]],
    config: &Config,
) -> Result<Vec<TextPartitionValues>, KrishivError> {
    check(columns, partitions)?;
    if let Ok(all) = typed(columns, partitions, config, None) {
        let whole = |values| TextPartitionValues {
            values,
            error: None,
        };
        return Ok(all.into_iter().map(whole).collect());
    }
    // Some text is no value: one at a time, to find which.
    let one = |texts: &&[String]| {
        let mut out = TextPartitionValues {
            values: Vec::with_capacity(columns.len()),
            error: None,
        };
        for (column, text) in columns.iter().zip(*texts) {
            let text = [std::slice::from_ref(text)];
            match typed(std::slice::from_ref(column), &text, config, None) {
                Ok(value) => out.values.extend(value.into_iter().flatten()),
                Err(e) => {
                    out.values.push(ScalarValue::Null);
                    out.error.get_or_insert(e);
                }
            }
        }
        out
    };
    Ok(partitions.iter().map(one).collect())
}

/// Refuses a partition with another number of texts than there are columns, and a column whose type has no
/// recorded result.
fn check(columns: &[TableColumn], partitions: &[&[String]]) -> Result<(), KrishivError> {
    if let Some(p) = partitions.iter().find(|p| p.len() != columns.len()) {
        return Err(InternalError {
            message: format!(
                "a partition with {} values for {} partition columns",
                p.len(),
                columns.len()
            ),
        }
        .into());
    }
    if let Some(column) = columns.iter().find(|c| !readable(&c.data_type)) {
        return Err(KrishivUnsupportedFeature {
            feature: format!(
                "a partition column of type {} ({})",
                column.data_type.simple_string(),
                column.name
            ),
        }
        .into());
    }
    Ok(())
}

/// The texts cast to the types of `columns`; the text `null` is NULL.
fn typed(
    columns: &[TableColumn],
    partitions: &[&[String]],
    config: &Config,
    null: Option<&str>,
) -> Result<Vec<Vec<ScalarValue>>, KrishivError> {
    let ansi = config
        .get(&ANSI_ENABLED)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(true);
    let zone = match config.get(&SESSION_TIME_ZONE).and_then(ConfigValue::as_str) {
        Some(name) => resolve_zone(name)?,
        None => ZoneRef::Fixed(FixedOffset(0)),
    };
    let options = CastOptions {
        mode: if ansi {
            CastMode::Ansi
        } else {
            CastMode::Legacy
        },
        time_zone: &zone,
    };
    let mut out: Vec<Vec<ScalarValue>> = partitions
        .iter()
        .map(|_| Vec::with_capacity(columns.len()))
        .collect();
    for (at, column) in columns.iter().enumerate() {
        let texts = partitions
            .iter()
            .map(|p| p.get(at).map(String::as_str).filter(|t| Some(*t) != null));
        if column.data_type == DataType::String {
            for (values, text) in out.iter_mut().zip(texts) {
                values.push(text.map_or(ScalarValue::Null, |t| ScalarValue::Utf8(t.to_owned())));
            }
            continue;
        }
        let texts: StringArray = texts.collect();
        // The cast kernel writes `Binary`; the view form of the type has the same bytes.
        let to = match column.data_type {
            DataType::Binary => arrow_schema::DataType::Binary,
            ref of => of.to_arrow(),
        };
        let typed = cast(&texts, &to, &options)?;
        for (row, values) in out.iter_mut().enumerate() {
            values.push(scalar_at(typed.as_ref(), row)?);
        }
    }
    Ok(out)
}

/// The types with a recorded Spark result (`tests/fixtures/spark-4.2.0/hive-partitions`).
fn readable(of: &DataType) -> bool {
    matches!(
        of,
        DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::String
            | DataType::Binary
            | DataType::Decimal(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use krishiv_common::error::ErrorClass;

    fn column(name: &str, data_type: DataType) -> TableColumn {
        TableColumn {
            name: name.to_owned(),
            data_type,
            nullable: true,
            char_varchar: None,
        }
    }

    fn values(
        of: DataType,
        texts: &[&str],
        config: &Config,
    ) -> Result<Vec<ScalarValue>, KrishivError> {
        let rows: Vec<Vec<String>> = texts.iter().map(|t| vec![(*t).to_owned()]).collect();
        let rows: Vec<&[String]> = rows.iter().map(Vec::as_slice).collect();
        let typed = typed_partition_values(&[column("p", of)], &rows, config)?;
        Ok(typed.into_iter().flatten().collect())
    }

    #[test]
    fn texts_are_read_as_the_declared_type_and_the_default_partition_is_null() {
        let config = Config::default();
        assert_eq!(
            values(
                DataType::Integer,
                &["007", "+8", " 9", DEFAULT_PARTITION],
                &config
            )
            .unwrap(),
            [
                ScalarValue::Int32(7),
                ScalarValue::Int32(8),
                ScalarValue::Int32(9),
                ScalarValue::Null
            ]
        );
        assert_eq!(
            values(DataType::String, &["007", DEFAULT_PARTITION], &config).unwrap(),
            [ScalarValue::Utf8("007".to_owned()), ScalarValue::Null]
        );
        assert_eq!(
            values(DataType::Date, &["1970-01-02"], &config).unwrap(),
            [ScalarValue::Date32(1)]
        );
    }

    #[test]
    fn a_text_that_is_no_value_fails_under_ansi_and_is_null_without_it() {
        let mut config = Config::default();
        let err = values(DataType::Integer, &["1", "abc"], &config).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::CastInvalidInput);
        config.set("spark.sql.ansi.enabled", "false").unwrap();
        assert_eq!(
            values(DataType::Integer, &["1", "abc"], &config).unwrap(),
            [ScalarValue::Int32(1), ScalarValue::Null]
        );
    }

    #[test]
    fn a_text_table_keeps_the_default_partitions_text_and_the_error_of_a_bad_one() {
        let mut config = Config::default();
        let columns = [
            column("s", DataType::String),
            column("i", DataType::Integer),
        ];
        let rows = [["a", "1"], [DEFAULT_PARTITION, DEFAULT_PARTITION]]
            .map(|r| r.map(str::to_owned).to_vec());
        let rows: Vec<&[String]> = rows.iter().map(Vec::as_slice).collect();
        let got = text_partition_values(&columns, &rows, &config).unwrap();
        let utf8 = |s: &str| ScalarValue::Utf8(s.to_owned());
        assert_eq!(got[0].values, [utf8("a"), ScalarValue::Int32(1)]);
        assert_eq!(got[0].error, None);
        assert_eq!(got[1].values, [utf8(DEFAULT_PARTITION), ScalarValue::Null]);
        let error = got[1].error.as_ref().unwrap();
        assert_eq!(error.error_class(), ErrorClass::CastInvalidInput);
        config.set("spark.sql.ansi.enabled", "false").unwrap();
        let got = text_partition_values(&columns, &rows, &config).unwrap();
        assert_eq!(got[1].values, [utf8(DEFAULT_PARTITION), ScalarValue::Null]);
        assert_eq!(got[1].error, None);
        assert!(text_partition_values(&columns, &[&[]], &config).is_err());
    }

    #[test]
    fn a_timestamp_is_read_in_the_session_zone() {
        let mut config = Config::default();
        config.set("spark.sql.session.timeZone", "+01:00").unwrap();
        assert_eq!(
            values(DataType::Timestamp, &["1970-01-01 01:00:01"], &config).unwrap(),
            [ScalarValue::TimestampMicros(1_000_000)]
        );
    }

    #[test]
    fn an_unrecorded_type_and_a_wrong_count_are_refused() {
        let config = Config::default();
        let err = values(DataType::Null, &["x"], &config).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
        assert!(err.to_string().contains("(p)"), "{err}");
        let columns = [column("p", DataType::String)];
        assert!(typed_partition_values(&columns, &[&[]], &config).is_err());
    }
}
