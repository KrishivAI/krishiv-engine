// SPDX-License-Identifier: Apache-2.0
//! Checks and names the table writes share.

use super::*;

/// A static overwrite of a partitioned table.
pub(in crate::table_commands) struct StaticOverwrite {
    /// The directory below the table's that is replaced; `None`: the whole table.
    pub(super) under: Option<String>,
}

/// How an overwrite of the partitioned `table` with the `statics` of its `PARTITION (...)` replaces
/// (Spark 4.2.0): `None` when only the partitions written are replaced, which is a `DYNAMIC` overwrite
/// that leaves some partition column to the query. Else everything matching `statics` is replaced,
/// even by a query with no rows.
pub(super) fn static_overwrite(
    env: &QueryEnv,
    table: &CatalogTable,
    statics: &[(String, String)],
    options: Option<&BTreeMap<String, OptionValue>>,
) -> Result<Option<StaticOverwrite>, KrishivError> {
    let mut merged: BTreeMap<String, OptionValue> = table
        .options
        .iter()
        .map(|(k, v)| (k.clone(), OptionValue::from_user(k, v)))
        .collect();
    merged.extend(
        options
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.clone())),
    );
    let columns = &table.layout.partition_columns;
    let full_spec = statics.len() == columns.len();
    if !full_spec && crate::session::partition_overwrite_is_dynamic(&env.config, &merged)? {
        return Ok(None);
    }
    // The static columns lead, in the table's order (`insert_partition_values`).
    let (names, segments): (Vec<String>, Vec<String>) = columns
        .iter()
        .map_while(|c| statics.iter().find(|(k, _)| k == c))
        .map(|(k, v)| (k.clone(), krishiv_io::partition::partition_segment(Some(v))))
        .unzip();
    let under =
        (!names.is_empty()).then(|| krishiv_io::partition::partition_dir_name(&names, &segments));
    Ok(Some(StaticOverwrite { under }))
}

/// What a table command does to the stored table it names.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    /// Only reads it (`ANALYZE TABLE`).
    Read,
    /// Writes or changes it.
    Write,
}
