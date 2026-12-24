// SPDX-License-Identifier: Apache-2.0
//! The static partition values of an `INSERT` into a declared catalog's table.

use super::*;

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
        for part in self.written_spec(spec, original).await? {
            let columns = &table.layout.partition_columns;
            let Some(column) = columns
                .iter()
                .find(|c| same_name(c, &part.key, case_sensitive))
            else {
                return Err(krishiv_common::error::NonPartitionColumn {
                    column_name: quote_identifier(&part.key),
                }
                .into());
            };
            if let Some(value) = part.value {
                statics.push((column.clone(), value));
            }
        }
        self.typed_partition_spec(table, &statics).await
    }
}
