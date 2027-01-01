// SPDX-License-Identifier: Apache-2.0
//! What a static overwrite forgets of the table's partitions.

use super::*;

impl Session {
    /// After a static overwrite: forgets the partitions matching `statics` (all of them when it is
    /// empty) that the write put no file in (`InsertIntoHadoopFsRelationCommand`, Spark 4.2.0). A
    /// partition outside the table's directory is kept: its files were not replaced. Only partitions
    /// `before` (the table as the statement read it) holds are forgotten: one a concurrent append
    /// registered meanwhile is not this overwrite's to drop.
    pub(crate) fn forget_replaced_partitions(
        &self,
        name: &TableName,
        statics: &[(String, String)],
        written: &[String],
        before: &CatalogTable,
    ) {
        let store = &self.state.catalog.store;
        loop {
            let Some(table) = store.table(&name.namespace, &name.name) else {
                return;
            };
            let case_sensitive = self.query_env().analysis.conf.case_sensitive;
            let written: Vec<_> = written
                .iter()
                .filter_map(|d| {
                    crate::partitions::spec_of_dir(
                        d,
                        &table.layout.partition_columns,
                        case_sensitive,
                    )
                })
                .collect();
            let mut changed = (*table).clone();
            changed.layout.partitions.retain(|p| {
                !p.location.starts_with(&table.location)
                    || !before.layout.partitions.iter().any(|b| b.spec == p.spec)
                    || !statics.iter().all(|kv| p.spec.contains(kv))
                    || written
                        .iter()
                        .any(|w| w.iter().all(|kv| p.spec.contains(kv)))
            });
            if changed == *table || store.replace_table(&table, changed) {
                return;
            }
        }
    }
}
