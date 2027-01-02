// SPDX-License-Identifier: Apache-2.0

//! The key of a declared catalog's table in one query: its name, version, metadata table and range of changes.

use std::collections::BTreeMap;

use krishiv_plan::analyzer::TableMeta;
use krishiv_plan::{Canonical, Pin, ReadSource, Scan, TableVersionSpec};

/// The key of a declared table in one query: the parts a scan of it names (catalog, namespace,
/// table, as the catalog spells them), what of the table it reads and the pin it was loaded at.
/// A branch or snapshot read and a current read may share a pin and still read other providers.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct DeclaredKey {
    pub(super) name: Vec<String>,
    pub(super) canonical: Canonical,
    pub(super) pin: Option<Pin>,
    /// The range options of a scan of `t.changes`: each range is a provider of its own. Not part of what the table was
    /// loaded as.
    pub(super) range: BTreeMap<String, String>,
}

/// The table of an Iceberg table's changes, as its [`Canonical::Metadata`] names it.
const CHANGES: &str = "changes";

/// The read options that choose what a scan of `t.changes` returns.
const CHANGES_OPTIONS: [&str; 5] = [
    "start-snapshot-id",
    "end-snapshot-id",
    "start-timestamp",
    "end-timestamp",
    "krishiv.read-delete-files",
];

impl DeclaredKey {
    /// The key of the table a catalog answered with `meta`.
    pub(crate) fn of(meta: &TableMeta) -> Self {
        Self {
            name: meta.ident.parts(),
            canonical: meta.canonical.clone(),
            pin: meta.pin,
            range: BTreeMap::new(),
        }
    }

    /// The key of the table a resolved scan reads; `None` for a scan of files or local rows, or
    /// one with a clause no catalog resolved.
    pub(crate) fn of_scan(scan: &Scan) -> Option<Self> {
        let ReadSource::Table {
            name,
            time_travel,
            options,
            ..
        } = &scan.source
        else {
            return None;
        };
        let canonical = Canonical::of_scan(time_travel.as_ref())?;
        let range = if canonical.metadata_table() == Some(CHANGES) {
            options
                .iter()
                .map(|(k, v)| (k.to_ascii_lowercase(), v))
                .filter(|(k, _)| {
                    let k = k.as_str();
                    CHANGES_OPTIONS.contains(&k) || TableVersionSpec::REFERENCE_OPTIONS.contains(&k)
                })
                .map(|(k, v)| (k, v.as_plain().unwrap_or_default().to_owned()))
                .collect()
        } else {
            BTreeMap::new()
        };
        Some(Self {
            name: name.clone(),
            canonical,
            pin: scan.version,
            range,
        })
    }

    /// The table's name, as its catalog spells it.
    pub(crate) fn name(&self) -> &[String] {
        &self.name
    }

    /// Whether the scan reads one of the table's metadata tables (`t.files`) in its place.
    pub(crate) fn is_metadata_table(&self) -> bool {
        self.canonical.metadata_table().is_some() && !self.is_changes()
    }

    /// Whether the scan reads the table's changes (`t.changes`) in its place.
    pub(crate) fn is_changes(&self) -> bool {
        self.canonical.metadata_table() == Some(CHANGES)
    }

    /// Whether the scan reads what is derived from the table (`t.files`, `t.changes`) and not its rows.
    pub(crate) fn is_derived(&self) -> bool {
        self.canonical.metadata_table().is_some()
    }

    /// The range options of a scan of the table's changes.
    pub(crate) fn range(&self) -> &BTreeMap<String, String> {
        &self.range
    }
}
