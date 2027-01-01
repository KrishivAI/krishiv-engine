// SPDX-License-Identifier: Apache-2.0
//! The static partition values of an `INSERT` into a declared catalog's table.

use super::*;

/// A static value that is the written string `__HIVE_DEFAULT_PARTITION__`, not NULL: Spark stores
/// that string in an Iceberg string column. Only [`static_value`] should read it.
const LITERAL_DEFAULT: &str = "\0__HIVE_DEFAULT_PARTITION__";

/// A static partition value as written to the table: `None` is NULL.
pub(crate) fn static_value(value: &str) -> Option<&str> {
    match value {
        LITERAL_DEFAULT => Some(krishiv_io::partition::DEFAULT_PARTITION),
        krishiv_io::partition::DEFAULT_PARTITION => None,
        other => Some(other),
    }
}

impl Session {
    /// [`Self::insert_partition_values`] for a declared catalog's table: every key, in the order
    /// written, must name an identity partition column (Spark's `ResolveInsertInto`), before the
    /// query's columns are counted.
    pub(crate) async fn insert_declared_partition_values(
        &self,
        table: &CatalogTable,
        spec: &PartitionSpec,
        original: &str,
    ) -> Result<Vec<(String, String)>, KrishivError> {
        let case_sensitive = self.query_env().analysis.conf.case_sensitive;
        let mut statics = Vec::new();
        // Delta keeps the reading of a directory name, where the default name is NULL.
        let keeps_text = !table.provider.eq_ignore_ascii_case("delta");
        for part in &spec.parts {
            let key = &part.key.value;
            let columns = &table.layout.partition_columns;
            let Some(column) = columns.iter().find(|c| same_name(c, key, case_sensitive)) else {
                return Err(krishiv_common::error::NonPartitionColumn {
                    column_name: quote_identifier(key),
                }
                .into());
            };
            let Some(e) = &part.value else {
                continue;
            };
            let value = match self.partition_value(e, original).await? {
                None => krishiv_io::partition::DEFAULT_PARTITION.to_owned(),
                Some(v)
                    if keeps_text
                        && v == krishiv_io::partition::DEFAULT_PARTITION
                        && table.columns.iter().any(|c| {
                            c.name == *column
                                && (matches!(c.data_type, DataType::String)
                                    || c.char_varchar.is_some())
                        }) =>
                {
                    LITERAL_DEFAULT.to_owned()
                }
                Some(v) => v,
            };
            statics.push((column.clone(), value));
        }
        self.typed_partition_spec(table, &statics).await
    }
}
