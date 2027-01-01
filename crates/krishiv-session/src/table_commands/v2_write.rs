// SPDX-License-Identifier: Apache-2.0
//! What a `DataFrameWriterV2` or `saveAsTable` write asks of the permanent catalog.

use std::collections::BTreeMap;

use krishiv_common::secret::OptionValue;

/// What [`Session::exec_write_v2`](crate::session::Session::exec_write_v2) writes: the table name as written and
/// the builder state of [`DataFrameWriterV2`](crate::DataFrameWriterV2).
/// Tables are managed (the writer has no `LOCATION`).
pub(crate) struct V2WriteSpec {
    /// The table name as written (`t`, `db.t` or `spark_catalog.db.t`).
    pub table: String,
    /// `using`: `None` for `spark.sql.sources.default`.
    pub provider: Option<String>,
    /// `option`/`options`: the table's options and its read options.
    pub options: BTreeMap<String, OptionValue>,
    /// `tableProperty`: the `TBLPROPERTIES`.
    pub properties: BTreeMap<String, String>,
    /// `partitionedBy` columns.
    pub partitioned_by: Vec<String>,
    /// `clusterBy` columns.
    pub cluster_by: Vec<String>,
    /// `bucketBy` and `sortBy` (a `saveAsTable` only).
    pub bucket: Option<krishiv_sql::ast::BucketSpec>,
    /// The SQL text of [`V2Mode::Overwrite`]'s condition.
    pub condition: Option<String>,
}

/// What [`Session::exec_write_v2`](crate::session::Session::exec_write_v2) does with the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum V2Mode {
    /// Create it; an existing table fails with `TABLE_OR_VIEW_ALREADY_EXISTS`.
    Create,
    /// Replace it (unsupported for file-source tables).
    Replace,
    /// Create or replace it (unsupported for file-source tables).
    CreateOrReplace,
    /// Append the rows to the existing table.
    Append,
    /// Replace the partitions the rows fall in (Delta and declared-catalog tables).
    OverwritePartitions,
    /// Replace the rows [`V2WriteSpec::condition`] selects (a declared catalog's table only).
    Overwrite,
}
