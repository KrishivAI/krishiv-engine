// SPDX-License-Identifier: Apache-2.0
//! The partition columns whose values a partition's path tells, for pruning and for the log files' deletes,
//! which carry only a key.
//!
//! Hudi keeps the partition columns in the data files too, but Spark takes them from the path, unless a key
//! generator writes something else there (a formatted timestamp) or the column orders the versions of a row.
//! That shows for the empty string, which shares the default partition with NULL: Spark reads NULL. Any other
//! value is the same in both places, so the path is used only for a column whose value it gives back exactly
//! in every partition read, and the files for the rest.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::types::Date32Type;
use arrow_cast::parse::Parser as _;
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::KrishivError;
use krishiv_io::ScalarValue;

use crate::error::refused;

/// What Hudi names the partition of rows without a value.
const DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

const FIELDS: &str = "hoodie.table.partition.fields";
const HIVE_STYLE: &str = "hoodie.datasource.write.hive_style_partitioning";
const URL_ENCODED: &str = "hoodie.datasource.write.partitionpath.urlencode";
/// The columns that order the versions of a row, by their names of Hudi 1.1 and before.
const ORDERING: [&str; 2] = [
    "hoodie.table.ordering.fields",
    "hoodie.table.precombine.field",
];
const KEY_GENERATOR: &str = "hoodie.table.keygenerator.";

/// Whether a table with these properties has partition columns.
pub(crate) fn partitioned(options: &HashMap<String, String>) -> bool {
    options.get(FIELDS).is_some_and(|f| !f.trim().is_empty())
}

/// The names of the partition columns of a table with these properties, in order, as `schema` writes them.
///
/// # Errors
/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` when the table is partitioned by something else than a column,
/// such as a field of a struct.
pub(crate) fn names(
    options: &HashMap<String, String>,
    schema: &Schema,
    table: &str,
) -> Result<Vec<String>, KrishivError> {
    let fields = options.get(FIELDS).map_or("", String::as_str);
    fields
        .split(',')
        // A custom key generator writes `name:type`.
        .map(|field| field.split(':').next().unwrap_or(field).trim())
        .filter(|name| !name.is_empty())
        .map(|name| {
            if schema.index_of(name).is_ok() {
                return Ok(name.to_owned());
            }
            let alike = |c: &&Arc<Field>| c.name().eq_ignore_ascii_case(name);
            let mut columns = schema.fields().iter().filter(alike);
            match (columns.next(), columns.next()) {
                (Some(c), None) => Ok(c.name().clone()),
                (Some(_), Some(_)) => Err(refused(
                    table,
                    &format!("the partition field {name}, which could be several columns of the Hudi table"),
                )),
                (None, _) => Err(refused(
                    table,
                    &format!("the partition field {name}, which is not a column of the Hudi table"),
                )),
            }
        })
        .collect()
}

/// The columns of `schema` that the paths of `partitions` tell, and per partition their values.
pub(crate) fn told<'a>(
    schema: &Schema,
    options: &HashMap<String, String>,
    partitions: impl Iterator<Item = &'a str>,
) -> (Vec<usize>, HashMap<String, Vec<ScalarValue>>) {
    let none = || (Vec::new(), HashMap::new());
    let flag = |key| {
        options
            .get(key)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    };
    let timestamps = options.iter().any(|(k, v)| {
        k.starts_with(KEY_GENERATOR) && {
            let v = v.to_ascii_uppercase();
            v.contains("TIMESTAMP") || v.contains("CUSTOM")
        }
    });
    let fields = options.get(FIELDS).map(String::as_str).unwrap_or_default();
    if fields.is_empty() || timestamps {
        return none();
    }
    let names: Vec<&str> = fields.split(',').map(str::trim).collect();
    let Some(columns) = names
        .iter()
        .map(|n| schema.index_of(n).ok())
        .collect::<Option<Vec<usize>>>()
    else {
        return none();
    };
    let ordering = ORDERING.iter().filter_map(|key| options.get(*key));
    let ordering: Vec<&str> = ordering.flat_map(|v| v.split(',')).map(str::trim).collect();
    let (hive, encoded) = (flag(HIVE_STYLE), flag(URL_ENCODED));
    let mut keep = vec![true; columns.len()];
    let mut values = HashMap::new();
    for path in partitions {
        if values.contains_key(path) {
            continue;
        }
        let parts: Vec<&str> = path.split('/').collect();
        if parts.len() != columns.len() {
            return none();
        }
        let row: Vec<Option<ScalarValue>> = parts
            .iter()
            .zip(&names)
            .zip(&columns)
            .map(|((part, name), &c)| {
                let text = if hive {
                    part.strip_prefix(name)?.strip_prefix('=')?
                } else {
                    part
                };
                let text = if encoded {
                    decoded(text)?
                } else {
                    text.to_owned()
                };
                if text == DEFAULT_PARTITION {
                    // The files tell the empty string from NULL, for a column Spark reads from them.
                    let null = schema.field(c).is_nullable() && !ordering.contains(name);
                    return null.then_some(ScalarValue::Null);
                }
                value(&text, schema.field(c).data_type())
            })
            .collect();
        for (keep, v) in keep.iter_mut().zip(&row) {
            *keep &= v.is_some();
        }
        values.insert(path.to_owned(), row);
    }
    let kept = |i: &usize| keep.get(*i).copied().unwrap_or(false);
    let values = values
        .into_iter()
        .map(|(path, row)| {
            let row = row.into_iter().enumerate();
            let row = row.filter(|(i, _)| kept(i)).filter_map(|(_, v)| v);
            (path, row.collect())
        })
        .collect();
    let columns = columns.into_iter().enumerate();
    let columns = columns.filter(|(i, _)| kept(i)).map(|(_, c)| c).collect();
    (columns, values)
}

/// The value of type `to` that is written `text`; `None` when another value may be written so too.
fn value(text: &str, to: &DataType) -> Option<ScalarValue> {
    // Only the text Java writes for the value: `007` is some other column's.
    let canonical = |v: String| v == text;
    Some(match to {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            ScalarValue::Utf8(text.to_owned())
        }
        DataType::Boolean => ScalarValue::Boolean(match text {
            "true" => true,
            "false" => false,
            _ => return None,
        }),
        DataType::Int8 => ScalarValue::Int8(
            text.parse()
                .ok()
                .filter(|v: &i8| canonical(v.to_string()))?,
        ),
        DataType::Int16 => ScalarValue::Int16(
            text.parse()
                .ok()
                .filter(|v: &i16| canonical(v.to_string()))?,
        ),
        DataType::Int32 => ScalarValue::Int32(
            text.parse()
                .ok()
                .filter(|v: &i32| canonical(v.to_string()))?,
        ),
        DataType::Int64 => ScalarValue::Int64(
            text.parse()
                .ok()
                .filter(|v: &i64| canonical(v.to_string()))?,
        ),
        DataType::Date32 if text.len() == 10 => ScalarValue::Date32(Date32Type::parse(text)?),
        _ => return None,
    })
}

/// `text` with its `%xx` escapes replaced; `None` for a malformed one.
fn decoded(text: &str) -> Option<String> {
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&b, tail)) = rest.split_first() {
        if b == b'%' {
            let (hex, tail) = tail.split_at_checked(2)?;
            out.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
            rest = tail;
        } else {
            out.push(b);
            rest = tail;
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("p", DataType::Utf8View, true),
            Field::new("n", DataType::Int32, true),
            Field::new("d", DataType::Date32, true),
        ])
    }

    fn options(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn a_partition_field_is_the_column_of_its_exact_name_first() {
        let int = |name: &str| Field::new(name, DataType::Int32, true);
        let two = Schema::new(vec![int("id"), int("AB"), int("ab")]);
        let of = |schema: &Schema, field: &str| names(&options(&[(FIELDS, field)]), schema, "t");
        assert_eq!(of(&two, "ab").unwrap(), ["ab"]);
        assert_eq!(of(&two, "AB").unwrap(), ["AB"]);
        assert_eq!(of(&two, "ID").unwrap(), ["id"]);
        assert!(of(&two, "Ab").is_err());
        assert!(of(&two, "x").is_err());
    }

    #[test]
    fn values_come_from_plain_and_hive_style_paths() {
        let plain = options(&[(FIELDS, "p,n")]);
        let (columns, values) = told(&schema(), &plain, ["a/1", "b/-2"].into_iter());
        assert_eq!(columns, [1, 2]);
        assert_eq!(
            values["b/-2"],
            [ScalarValue::Utf8("b".into()), ScalarValue::Int32(-2)]
        );
        let hive = options(&[(FIELDS, "p,d"), (HIVE_STYLE, "true"), (URL_ENCODED, "true")]);
        let (columns, values) = told(&schema(), &hive, ["p=a%2Fb/d=1970-01-03"].into_iter());
        assert_eq!(columns, [1, 3]);
        assert_eq!(
            values["p=a%2Fb/d=1970-01-03"],
            [ScalarValue::Utf8("a/b".into()), ScalarValue::Date32(2)]
        );
    }

    #[test]
    fn a_column_the_path_does_not_tell_is_left_out() {
        let two = options(&[(FIELDS, "p,n")]);
        // The default partition holds NULL and the empty string: Spark reads both as NULL.
        let paths = [
            "a/1",
            "__HIVE_DEFAULT_PARTITION__/__HIVE_DEFAULT_PARTITION__",
        ];
        let (columns, values) = told(&schema(), &two, paths.into_iter());
        assert_eq!(columns, [1, 2]);
        assert_eq!(values[paths[1]], [ScalarValue::Null, ScalarValue::Null]);
        // Spark reads a column that orders the versions from the files.
        for key in ORDERING {
            let ordered = options(&[(FIELDS, "p,n"), (key, "p")]);
            let (columns, values) = told(&schema(), &ordered, paths.into_iter());
            assert_eq!(columns, [2]);
            assert_eq!(values[paths[1]], [ScalarValue::Null]);
        }
        // Not what Java writes for 7, a value with a slash in it, a key generator that formats.
        assert_eq!(told(&schema(), &two, ["a/007"].into_iter()).0, [1]);
        assert!(told(&schema(), &two, ["a/b/1"].into_iter()).0.is_empty());
        let formatted = options(&[
            (FIELDS, "p"),
            ("hoodie.table.keygenerator.type", "TIMESTAMP"),
        ]);
        assert!(told(&schema(), &formatted, ["a"].into_iter()).0.is_empty());
        assert!(
            told(&schema(), &options(&[]), std::iter::once(""))
                .0
                .is_empty()
        );
    }
}
