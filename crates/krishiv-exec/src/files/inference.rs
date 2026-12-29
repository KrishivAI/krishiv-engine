// SPDX-License-Identifier: Apache-2.0
//! Which listed files a read scans, which its schema inference opens, and how it merges them.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_schema::{FieldRef, Schema, SchemaRef};
use krishiv_common::config::{ConfigValue, IO_PARQUET_INFER_EMPTY_FILES};
use krishiv_common::error::ColumnAlreadyExists;
use krishiv_common::secret::OptionValue;
use krishiv_io::FileRef;
use krishiv_types::DataType;

use super::{FileReads, merge_schemas, schemas_refused};
use crate::error::Result;

/// Takes the zero-byte files out of `files` (no Spark line scans one) and returns the files schema
/// inference opens when they are not the scanned ones: `all` (every listed file, where the partition
/// layout left some unread), else `files` as they were. With `skip`, inference leaves them out too.
pub(super) fn scanned_files(
    files: &mut Vec<FileRef>,
    all: Option<Vec<FileRef>>,
    skip: bool,
) -> Option<Vec<FileRef>> {
    let mut inferred = all;
    if files.iter().any(|f| f.size == 0) {
        inferred.get_or_insert_with(|| files.clone());
        files.retain(|f| f.size > 0);
    }
    if skip && let Some(inferred) = inferred.as_mut() {
        inferred.retain(|f| f.size > 0);
    }
    inferred
}

/// Merges the schemas of a read's files as its format does.
pub(super) fn merge_file_schemas(
    format: &str,
    a: &SchemaRef,
    b: &SchemaRef,
    case_sensitive: bool,
) -> Result<SchemaRef> {
    if format == "vortex" {
        merge_equal_types(a, b)
    } else {
        merge_schemas(a, b, case_sensitive)
    }
}

/// vortex-spark's merge (0.97.0 on Spark 4.2.0 and 4.3.0, `session.json`): the columns of `a`, then
/// those only in `b`, by exact name whatever `spark.sql.caseSensitive` says. A column in both must have
/// one type: decimals do not widen and structs do not merge.
fn merge_equal_types(a: &SchemaRef, b: &SchemaRef) -> Result<SchemaRef> {
    let named = |s: &SchemaRef, name: &str| s.fields().iter().find(|f| f.name() == name).cloned();
    let spark_type = |f: &FieldRef| DataType::from_arrow_field(f).map(|t| t.as_nullable());
    let mut merged = Vec::with_capacity(a.fields().len());
    for x in a.fields() {
        merged.push(match named(b, x.name()) {
            None => Arc::clone(x),
            Some(y) => {
                if !matches!((spark_type(x), spark_type(&y)), (Ok(x), Ok(y)) if x == y) {
                    return Err(schemas_refused(a, b, x, &y));
                }
                let nullable = x.is_nullable() || y.is_nullable();
                Arc::new(x.as_ref().clone().with_nullable(nullable))
            }
        });
    }
    let only_b = b.fields().iter().filter(|y| named(a, y.name()).is_none());
    merged.extend(only_b.cloned());
    Ok(Arc::new(Schema::new_with_metadata(
        merged,
        a.metadata().clone(),
    )))
}

/// Refuses a merged schema with two columns of one name: a merge by exact name leaves `id` beside `ID`.
///
/// # Errors
/// `COLUMN_ALREADY_EXISTS` naming the column.
pub(super) fn no_duplicate_columns(schema: &SchemaRef, case_sensitive: bool) -> Result<()> {
    let mut seen = HashSet::with_capacity(schema.fields().len());
    for f in schema.fields() {
        let name = if case_sensitive {
            f.name().clone()
        } else {
            f.name().to_lowercase()
        };
        let column_name = format!("`{}`", name.replace('`', "``"));
        if !seen.insert(name) {
            return Err(ColumnAlreadyExists { column_name }.into());
        }
    }
    Ok(())
}

impl FileReads {
    /// Whether `format`'s schema inference leaves zero-byte files out: ORC's always (Spark's
    /// `OrcUtils.readSchema` skips a zero-length file, so one alone is `UNABLE_TO_INFER_SCHEMA`),
    /// Parquet's under the Spark 4.3 profile (`krishiv.io.parquet.inferFromEmptyFiles` off). Up to
    /// 4.2 Parquet opens them and fails; CSV, JSON and text infer from them what an empty file gives.
    pub(super) fn skips_empty_files(&self, format: &str) -> bool {
        format == "orc"
            || (format == "parquet"
                && !matches!(
                    self.session.get(&IO_PARQUET_INFER_EMPTY_FILES),
                    Some(ConfigValue::Bool(true))
                ))
    }

    /// Whether the read asks to merge the files' schemas: the
    /// `mergeSchema` option, else `spark.sql.<format>.mergeSchema` (a
    /// boolean conf, trimmed). Parquet and ORC read the option with
    /// `toBoolean`, not trimmed, so another value fails as in Spark (4.2.1
    /// and 4.3.0 runs, `file-bool-options.json`). Vortex has an option of its own,
    /// `vortex.mergeSchema`, true unless given, and reads neither of the others.
    pub(super) fn merges_schemas(
        &self,
        format: &str,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<bool> {
        if format == "vortex" {
            const OPTION: &str = "vortex.mergeSchema";
            let given = options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(OPTION))
                .and_then(|(_, v)| v.as_plain());
            return given.map_or(Ok(true), |v| {
                krishiv_kernels::text::option_to_boolean(format, OPTION, v)
            });
        }
        let on = |v: &str| v.trim().eq_ignore_ascii_case("true");
        let option = options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("mergeSchema"))
            .map(|(_, v)| match v.as_plain() {
                Some(v) if matches!(format, "parquet" | "orc") => {
                    krishiv_kernels::text::option_to_boolean(format, "mergeSchema", v)
                }
                v => Ok(v.is_some_and(on)),
            })
            .transpose()?;
        Ok(option.unwrap_or_else(|| {
            self.session
                .get_unregistered(&format!("spark.sql.{format}.mergeSchema"))
                .is_some_and(on)
        }))
    }
}
