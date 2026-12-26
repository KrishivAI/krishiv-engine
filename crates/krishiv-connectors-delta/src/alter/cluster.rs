// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE … CLUSTER BY (…)` and `CLUSTER BY NONE`: one commit (`CLUSTER BY`) with the table's
//! new `delta.clustering` domain. A table without the `clustering` feature also gets its protocol
//! and metadata, as delta-spark writes them (`tests/fixtures/delta-4.4.1/OPTIMIZE.json`).

use std::collections::BTreeMap;

use delta_kernel::KernelError;
use krishiv_common::error::{
    DeltaAlterTableClusterByOnPartitionedTableNotAllowed, InternalError, KrishivError,
    UnsupportedFeatureTableOperation,
};
use serde_json::Map;

use crate::clustering::{self, Clause, FEATURE};
use crate::commit::metadata::{MetadataCommit, commit_metadata};
use crate::commit::protocol::{Protocol, close};
use crate::error::from_kernel;
use crate::features::{WriteProtocol, check_write};
use crate::table::DeltaTable;

impl DeltaTable {
    /// Makes `columns` (name paths as the statement wrote them; none for `NONE`) the table's
    /// liquid clustering columns, and gives the version of the commit. Files already written
    /// keep their layout until `OPTIMIZE`. `table` is the name as errors quote it.
    ///
    /// # Errors
    /// `DELTA_ALTER_TABLE_CLUSTER_BY_ON_PARTITIONED_TABLE_NOT_ALLOWED` for a partitioned table,
    /// what delta-spark refuses in `CLUSTER BY` (a missing, repeated or unorderable column, one
    /// without statistics, or more than four), `DELTA_UNSUPPORTED_FEATURES_FOR_WRITE`, or a
    /// lost race with another change of the table's metadata.
    pub async fn cluster_by(
        &self,
        table: &str,
        columns: &[Vec<String>],
        case_sensitive: bool,
        user_metadata: Option<String>,
    ) -> Result<u64, KrishivError> {
        let snapshot = self.snapshot();
        check_write(table, &WriteProtocol::of(snapshot))?;
        if snapshot.table_properties().enable_in_commit_timestamps == Some(true) {
            return Err(UnsupportedFeatureTableOperation {
                table_name: table.to_owned(),
                operation: "ALTER TABLE on a Delta table with in-commit timestamps".to_owned(),
            }
            .into());
        }
        if !self.partition_columns().is_empty() {
            return Err(DeltaAlterTableClusterByOnPartitionedTableNotAllowed {}.into());
        }
        let old = self.clustering().await?.unwrap_or_default();
        let config = snapshot.table_configuration();
        let properties: BTreeMap<String, String> = config
            .metadata()
            .configuration()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let new = clustering::resolve(
            Clause::Alter,
            &snapshot.schema(),
            columns,
            case_sensitive,
            config.column_mapping_mode(),
            &properties,
        )?;
        let read = Protocol::of_snapshot(snapshot);
        let (protocol, metadata) = if read.supports(FEATURE) {
            (None, None)
        } else {
            let protocol = close(&read, &[FEATURE.to_owned()], &[])
                .map_err(|message| KrishivError::from(InternalError { message }))?
                .map(|p| p.to_action()["protocol"].clone());
            let mut metadata = serde_json::to_value(config.metadata())
                .map_err(|e| from_kernel(&KernelError::generic(e.to_string()), table))?;
            if let Some(body) = metadata.as_object_mut() {
                body.retain(|_, v| !v.is_null());
            }
            (protocol, Some(metadata))
        };
        let parameters = Map::from_iter([
            (
                "newClusteringColumns".to_owned(),
                clustering::names(&new).join(",").into(),
            ),
            (
                "oldClusteringColumns".to_owned(),
                clustering::names(&old).join(",").into(),
            ),
        ]);
        let change = MetadataCommit {
            table: table.to_owned(),
            operation: "CLUSTER BY".to_owned(),
            parameters,
            metadata,
            protocol,
            domain: Some(clustering::domain(
                new.iter().map(|c| c.physical.as_slice()),
            )),
            user_metadata,
        };
        let committed =
            commit_metadata(self.engine(), snapshot, change, self.retry_limits()).await?;
        Ok(committed.version)
    }
}
