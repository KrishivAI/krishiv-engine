// SPDX-License-Identifier: Apache-2.0
//! Which version of each table a materialized view's query reads, for Delta tables and for the
//! Iceberg tables of a declared catalog.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::planner::TableIdentity;
use krishiv_io::ScanOptions;
use krishiv_plan::{LogicalPlan, ReadSource, Scan};
use twox_hash::XxHash3_128;

use super::QueryCatalog;
use super::declared_pins::Pins;
use super::file_tables::is_pinned;
use super::scans::collect_scans;
use crate::catalog_registry::DeclaredKey;

/// A table as a view's state records it: where it is, and `<table id>@<version>`.
type Recorded = (String, String);

/// The read options and the configuration under which a scan passes over files it cannot read.
const IGNORE_OPTIONS: [&str; 2] = ["ignoreMissingFiles", "ignoreCorruptFiles"];

/// What a query reads.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SourcesRead {
    /// `<table id>@<version>` by where the table is.
    pub(crate) versions: BTreeMap<String, String>,
    /// Which table each name in the query is: the name's parts, and where the table is.
    places: BTreeSet<(Vec<String>, String)>,
}

impl SourcesRead {
    /// A hash of which table each name is.
    pub(crate) fn places_hash(&self) -> u128 {
        // Every part with its length, so that two different lists never give the same bytes.
        let mut bytes = Vec::new();
        for (name, place) in &self.places {
            bytes.extend((name.len() as u64).to_le_bytes());
            for part in name.iter().chain([place]) {
                bytes.extend((part.len() as u64).to_le_bytes());
                bytes.extend(part.as_bytes());
            }
        }
        XxHash3_128::oneshot(&bytes)
    }
}

impl QueryCatalog {
    /// The version this query reads of every table `plan` scans, by where the table is; `None` when one of
    /// them has no version that says whether it changed: another kind of source, time travel, an Iceberg table
    /// without a snapshot, or a read that passes over files that are missing or corrupt. Opens the declared tables that are not open yet.
    ///
    /// # Errors
    /// As opening the tables.
    pub(crate) async fn source_versions(
        &self,
        plan: &LogicalPlan,
        config: &Config,
    ) -> Result<Option<SourcesRead>, KrishivError> {
        Box::pin(self.open_declared(plan)).await?;
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        let mut read = SourcesRead::default();
        for scan in scans {
            let Some((table, at)) = self.scan_version(scan, config).await? else {
                return Ok(None);
            };
            if let ReadSource::Table { name, .. } = &scan.source {
                read.places.insert((name.clone(), table.clone()));
            }
            // Two names of one table can have been opened at two versions: one record cannot hold both.
            let before = read.versions.insert(table, at.clone());
            if before.is_some_and(|v| v != at) {
                return Ok(None);
            }
        }
        Ok(Some(read))
    }

    /// Checks that every declared table `plan` reads under a name in `pins` is the table pinned under it. The tables
    /// are open.
    ///
    /// # Errors
    /// As [`Pins::check_name`].
    pub(crate) fn check_pinned_names(
        &self,
        plan: &LogicalPlan,
        pins: &Pins,
    ) -> Result<(), KrishivError> {
        if pins.is_empty() {
            return Ok(());
        }
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        for key in scans.into_iter().filter_map(DeclaredKey::of_scan) {
            if key.reads_current() {
                let identity = self.declared_provider(&key).and_then(|p| p.identity());
                pins.check_name(identity.as_ref(), key.name())?;
            }
        }
        Ok(())
    }

    async fn scan_version(
        &self,
        scan: &Scan,
        config: &Config,
    ) -> Result<Option<Recorded>, KrishivError> {
        // What such a scan reads depends on the files that are there, which no version says.
        let session = ScanOptions::from_config(config);
        if session.ignore_missing_files || session.ignore_corrupt_files || ignores(&scan.source) {
            return Ok(None);
        }
        if is_pinned(scan) {
            return Ok(None);
        }
        if let Some(identity) = self.declared_identity(scan) {
            return Ok(iceberg_version(&identity));
        }
        let Some((key, source, ..)) = self.file_scan(scan) else {
            return Ok(None);
        };
        if !crate::delta::is_delta(&source) || ignores(&source) {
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

/// Whether an option of the read makes it pass over files it cannot read.
fn ignores(source: &ReadSource) -> bool {
    let (ReadSource::Table { options, .. } | ReadSource::Files { options, .. }) = source else {
        return false;
    };
    options.iter().any(|(key, value)| {
        IGNORE_OPTIONS.iter().any(|o| key.eq_ignore_ascii_case(o))
            && OptionValue::as_plain(value).is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
    })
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

    #[test]
    fn a_read_that_passes_over_files_is_known_by_its_option() {
        let read = |key: &str, value: &str| {
            let value = OptionValue::from_user(key, value);
            ignores(&ReadSource::Table {
                name: vec!["t".to_owned()],
                options: BTreeMap::from([(key.to_owned(), value)]),
                time_travel: None,
            })
        };
        assert!(read("ignoreMissingFiles", "true") && read("ignorecorruptfiles", "TRUE"));
        assert!(!read("ignoreMissingFiles", "false") && !read("mergeSchema", "true"));
    }

    #[test]
    fn the_hash_of_the_places_tells_which_name_is_which() {
        let hash = |places: &[(&str, &str)]| {
            let of = |(name, place): &(&str, &str)| (vec![(*name).to_owned()], (*place).to_owned());
            let places = places.iter().map(of).collect();
            SourcesRead {
                places,
                ..SourcesRead::default()
            }
            .places_hash()
        };
        let one = hash(&[("a", "x"), ("b", "y")]);
        assert_eq!(one, hash(&[("b", "y"), ("a", "x")]));
        assert_ne!(one, hash(&[("a", "y"), ("b", "x")]));
        assert_ne!(hash(&[("ab", "c")]), hash(&[("a", "bc")]));
    }
}
