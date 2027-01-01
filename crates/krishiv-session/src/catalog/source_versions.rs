// SPDX-License-Identifier: Apache-2.0
//! Which version of each table a materialized view's query reads, for Delta tables and for the
//! Iceberg tables of a declared catalog.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_exec::planner::TableIdentity;
use krishiv_plan::{LogicalPlan, Scan};

use super::QueryCatalog;
use super::file_tables::is_pinned;
use super::scans::collect_scans;
use crate::catalog_registry::DeclaredKey;

/// A table as a view's state records it: where it is, and `<table id>@<version>`.
type Recorded = (String, String);

impl QueryCatalog {
    /// The version this query reads of every table `plan` scans, by where the table is; `None` when one of
    /// them has no version that says whether it changed: another kind of source, time travel, or an Iceberg
    /// table without a snapshot. Opens the declared tables that are not open yet.
    ///
    /// # Errors
    /// As opening the tables.
    pub(crate) async fn source_versions(
        &self,
        plan: &LogicalPlan,
    ) -> Result<Option<BTreeMap<String, String>>, KrishivError> {
        Box::pin(self.open_declared(plan)).await?;
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        let mut versions = BTreeMap::new();
        for scan in scans {
            let Some((table, at)) = self.scan_version(scan).await? else {
                return Ok(None);
            };
            // Two names of one table can have been opened at two versions: one record cannot hold both.
            if versions.insert(table, at.clone()).is_some_and(|v| v != at) {
                return Ok(None);
            }
        }
        Ok(Some(versions))
    }

    async fn scan_version(&self, scan: &Scan) -> Result<Option<Recorded>, KrishivError> {
        if is_pinned(scan) {
            return Ok(None);
        }
        if let Some(identity) = self.declared_identity(scan) {
            return Ok(iceberg_version(&identity));
        }
        let Some((key, source, ..)) = self.file_scan(scan) else {
            return Ok(None);
        };
        if !crate::delta::is_delta(&source) {
            return Ok(None);
        }
        let name = self.delta_name(&key);
        Ok(Some(self.delta.root_version(&source, name).await?))
    }

    /// Every table `plan` reads at its latest version: where it is, and when that version was committed;
    /// `None` when that is not known, as for an Iceberg table.
    ///
    /// # Errors
    /// As opening the tables.
    pub(crate) async fn source_times(
        &self,
        plan: &LogicalPlan,
    ) -> Result<Vec<(String, Option<i64>)>, KrishivError> {
        Box::pin(self.open_declared(plan)).await?;
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        let mut sources = Vec::new();
        for scan in scans {
            if is_pinned(scan) {
                continue;
            }
            if let Some(identity) = self.declared_identity(scan) {
                sources.extend(identity.location.map(|at| (at, None)));
            } else if let Some((key, source, ..)) = self.file_scan(scan)
                && crate::delta::is_delta(&source)
            {
                let name = self.delta_name(&key);
                sources.push(self.delta.root_commit_time(&source, name).await?);
            }
        }
        Ok(sources)
    }

    /// The identity of the declared catalog's table `scan` reads.
    fn declared_identity(&self, scan: &Scan) -> Option<TableIdentity> {
        self.declared_provider(&DeclaredKey::of_scan(scan)?)?
            .identity()
    }
}

/// How the state records an Iceberg table. A branch or tag is a table of its own there: it has its own newest
/// snapshot.
fn iceberg_version(identity: &TableIdentity) -> Option<Recorded> {
    if identity.format.as_deref() != Some("iceberg") {
        return None;
    }
    let (location, id) = (identity.location.as_ref()?, identity.table_uuid.as_ref()?);
    // The state keeps versions as `u64`; a negative id, which the format does not forbid, has no place there.
    let snapshot: u64 = identity.snapshot_id.as_ref()?.parse().ok()?;
    let table = match identity.reference.as_deref() {
        None | Some("main") => location.clone(),
        Some(reference) => format!("{location}#{reference}"),
    };
    Some((table, format!("{id}@{snapshot}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(snapshot: Option<&str>, reference: Option<&str>) -> TableIdentity {
        let mut identity = TableIdentity::of_format("iceberg");
        identity.table_uuid = Some("u-1".to_owned());
        identity.snapshot_id = snapshot.map(str::to_owned);
        identity.reference = reference.map(str::to_owned);
        identity.location = Some("file:///t".to_owned());
        identity
    }

    fn recorded(at: &str, version: &str) -> Option<Recorded> {
        Some((at.to_owned(), version.to_owned()))
    }

    #[test]
    fn an_iceberg_table_is_recorded_by_its_id_and_snapshot() {
        let largest = i64::MAX.to_string();
        assert_eq!(
            iceberg_version(&table(Some(&largest), None)),
            recorded("file:///t", &format!("u-1@{largest}"))
        );
        assert_eq!(
            iceberg_version(&table(Some("7"), Some("main"))),
            recorded("file:///t", "u-1@7")
        );
        assert_eq!(
            iceberg_version(&table(Some("7"), Some("audit"))),
            recorded("file:///t#audit", "u-1@7")
        );
    }

    #[test]
    fn a_table_without_a_usable_snapshot_has_no_version() {
        assert_eq!(iceberg_version(&table(None, None)), None);
        assert_eq!(iceberg_version(&table(Some("-7"), None)), None);
        let mut other = table(Some("7"), None);
        other.format = Some("delta".to_owned());
        assert_eq!(iceberg_version(&other), None);
    }
}
