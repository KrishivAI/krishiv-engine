// SPDX-License-Identifier: Apache-2.0
//! Reading the tables of declared catalogs (design P3-T067 PR-58b): the analysis recorded each
//! table a declared catalog loaded (`DeclaredLoads`); before planning, every scanned one is opened
//! once on the executor's I/O runtime, and its scans read that provider.
//!
//! In server mode every file such a table reads (metadata, manifests, data and delete files) is
//! confined to `krishiv.io.local.allowedRoots` and `krishiv.io.objectStore.allowedPrefixes`
//! (ADR 0046 §3a), with the server's own store configuration: a location outside them is the
//! catalog's fault, `KRISHIV_CATALOG_LOCATION_REFUSED` naming the catalog and the table, never the
//! location. Embedded use is not confined, as for reads by path.

use std::sync::Arc;

use krishiv_common::error::{KrishivCatalogLocationRefused, KrishivError};
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::{LocatedPath, PathLocator};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::analyzer::timestamp_micros;
use krishiv_plan::{LogicalPlan, ReadSource, Scan, TableVersionSpec, TimeTravelOption};

use super::scans::collect_scans;
use super::{CATALOG, QueryCatalog, run_on, unsupported};
use crate::access::PathPrefixPolicy;
use crate::catalog_registry::{DeclaredKey, ScanInputs};

/// The rule a confined location breaks, as the error names it.
const OUTSIDE: &str = "outside the allowed roots and prefixes";

impl QueryCatalog {
    /// What this query loaded from declared catalogs.
    pub(crate) fn declared_loads(&self) -> &Arc<crate::catalog_registry::DeclaredLoads> {
        self.system.catalogs.loads()
    }

    /// Whether `scan` reads a declared catalog's table.
    pub(super) fn is_declared_scan(&self, scan: &Scan) -> bool {
        DeclaredKey::of_scan(scan)
            .is_some_and(|key| self.system.catalogs.loads().loaded(&key).is_some())
    }

    /// The declared catalog `name` as this query's principal sees it; `None` for a hidden or
    /// undeclared name.
    pub(crate) fn declared_catalog(
        &self,
        name: &str,
    ) -> Option<Arc<dyn krishiv_plan::analyzer::Catalog>> {
        self.system.catalogs.catalog(name)
    }

    /// The provider opened for `key`.
    pub(crate) fn declared_provider(&self, key: &DeclaredKey) -> Option<Arc<dyn TableProvider>> {
        self.system.catalogs.loads().opened(key)
    }

    /// Opens every declared table `plan` scans (subqueries included) that is not open yet.
    ///
    /// # Errors
    /// The table's refusal or failure to open; `KRISHIV_INVALID_CONFIG_VALUE` for a confinement
    /// setting that does not parse (server mode).
    pub(super) async fn open_declared(&self, plan: &LogicalPlan) -> Result<(), KrishivError> {
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        for scan in scans {
            if let ReadSource::Table { options, .. } = &scan.source
                && let Some(key) = DeclaredKey::of_scan(scan)
            {
                self.open_declared_table(&key, options).await?;
            }
        }
        Ok(())
    }

    /// Opens the declared table this query loaded as `key` as the target of a
    /// write ([`DeclaredTable::open_for_write`]), in place of a provider a scan of it opened
    /// before (`INSERT INTO t SELECT * FROM t`); the other tables of the query keep theirs.
    ///
    /// # Errors
    /// As [`Self::open_declared`], and a refusal to write the table.
    pub(crate) async fn open_write_target(&self, key: &DeclaredKey) -> Result<(), KrishivError> {
        self.open_declared_as(key, &std::collections::BTreeMap::new(), true)
            .await
    }

    /// Opens the declared table this query loaded as `key` (a scan of it reads
    /// with `options`), unless it is open already; a name this query loaded from no declared
    /// catalog is left alone. A write into the table opens its target so too (W1 step 2).
    ///
    /// # Errors
    /// As [`Self::open_declared`].
    pub(crate) async fn open_declared_table(
        &self,
        key: &DeclaredKey,
        options: &std::collections::BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        self.open_declared_as(key, options, false).await
    }

    async fn open_declared_as(
        &self,
        key: &DeclaredKey,
        options: &std::collections::BTreeMap<String, OptionValue>,
        target: bool,
    ) -> Result<(), KrishivError> {
        let loads = Arc::clone(self.system.catalogs.loads());
        if loads.loaded(key).is_some() {
            refuse_snapshot_options(key.name(), options)?;
        }
        if !target && loads.opened(key).is_some() {
            return Ok(());
        }
        let (Some(table), Some(query)) = (loads.loaded(key), loads.inputs()) else {
            return Ok(());
        };
        let inputs = query.scan_inputs(key.name())?;
        let opened = if target || query.write {
            table.open_for_write(inputs)
        } else {
            table.open(inputs)
        };
        let provider = run_on(&self.scans.runtime, opened).await?;
        loads.put_opened(key.clone(), provider);
        Ok(())
    }

    /// The declared table this query loaded as `key`, opened as the target of a streaming query;
    /// `None` for a table that takes none.
    ///
    /// # Errors
    /// As [`Self::open_write_target`].
    #[cfg(feature = "streaming")]
    pub(crate) async fn open_stream_target(
        &self,
        key: &DeclaredKey,
    ) -> Result<Option<Arc<dyn crate::stream_target::StreamTarget>>, KrishivError> {
        let loads = self.system.catalogs.loads();
        let (Some(table), Some(query)) = (loads.loaded(key), loads.inputs()) else {
            return Ok(None);
        };
        let opened = table.open_stream_target(query.scan_inputs(key.name())?);
        run_on(&self.scans.runtime, opened).await
    }

    /// The declared table this query loaded as `name`, opened as the source of a streaming query;
    /// `None` for a table no declared catalog loaded, or one that cannot be streamed. `options`
    /// are the reader's, as written.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for an option that chooses a snapshot, a range or a ref;
    /// Spark's refusal of `versionAsOf` and `timestampAsOf`; the failures of opening the table.
    #[cfg(feature = "streaming")]
    pub(crate) async fn open_stream_source(
        &self,
        name: &[String],
        options: &std::collections::BTreeMap<String, OptionValue>,
        read: crate::catalog_registry::StreamRead,
    ) -> Result<Option<crate::stream_sources::BuiltStreamSource>, KrishivError> {
        let loads = self.system.catalogs.loads();
        let (Some(table), Some(query)) = (loads.loaded_as(name), loads.inputs()) else {
            return Ok(None);
        };
        refuse_snapshot_options(name, options)?;
        if let Some(refused) = option_travel_refusal(options, || relation_id(name)) {
            return Err(refused);
        }
        let reference = options.keys().find(|key| {
            TableVersionSpec::REFERENCE_OPTIONS
                .iter()
                .any(|option| key.eq_ignore_ascii_case(option))
        });
        if let Some(key) = reference {
            return Err(unsupported(&format!(
                "the Iceberg read option {key} on a stream of {}",
                relation_id(name)
            )));
        }
        let opened = table.open_stream_source(query.scan_inputs(name)?, read);
        run_on(&self.scans.runtime, opened).await
    }
}

/// Iceberg's read options that choose an incremental range of snapshots, or an internal task set that chooses the
/// files (`SparkReadOptions`; keys are case-insensitive there). Neither is read yet, so each is refused rather than
/// ignored. The options that name one snapshot are the analyzer's (`TableVersionSpec::REFERENCE_OPTIONS`).
const SNAPSHOT_OPTIONS: &[&str] = &[
    "start-snapshot-id",
    "end-snapshot-id",
    "start-timestamp",
    "end-timestamp",
    "scan-task-set-id",
];

/// Refuses a read of the declared table `name` with an option that would choose other rows
/// (above): reading one snapshot instead would return the wrong ones.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` naming the option.
pub(super) fn refuse_snapshot_options(
    name: &[String],
    options: &std::collections::BTreeMap<String, OptionValue>,
) -> Result<(), KrishivError> {
    for key in options.keys() {
        let lower = key.to_ascii_lowercase();
        if SNAPSHOT_OPTIONS.contains(&lower.as_str()) {
            return Err(unsupported(&format!(
                "the Iceberg read option {key} on {} (changes between snapshots are not read)",
                relation_id(name)
            )));
        }
    }
    Ok(())
}

/// Spark's refusal of a `timestampAsOf` text that is no timestamp, printed as a SQL string literal.
pub(super) fn invalid_timestamp_option(text: &str) -> KrishivError {
    krishiv_common::error::InvalidTimeTravelTimestampExprOption {
        expr: format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'")),
    }
    .into()
}

/// Spark's refusal of the time travel read options (`versionAsOf`, `timestampAsOf`) on a relation
/// that cannot travel, named `relation_id`; `None` when the options ask for no time travel.
pub(super) fn option_travel_refusal(
    options: &std::collections::BTreeMap<String, OptionValue>,
    relation_id: impl FnOnce() -> String,
) -> Option<KrishivError> {
    let travel = TableVersionSpec::from_reader_options(options, |t| timestamp_micros(t, None))?;
    Some(match travel {
        TimeTravelOption::Both => krishiv_common::error::InvalidTimeTravelSpec {}.into(),
        TimeTravelOption::InvalidTimestamp(t) => invalid_timestamp_option(&t),
        // A version or a timestamp; a later variant is refused too.
        _ => krishiv_common::error::UnsupportedFeatureTimeTravel {
            relation_id: relation_id(),
        }
        .into(),
    })
}

/// The refusal of change feed read options that bound a range on a view or a `WITH`
/// definition (`table_changes` rides on them): inlining it would drop them and answer with the
/// view's own rows. Without a range a view drops them, as Spark does.
pub(super) fn option_feed_refusal(
    options: &std::collections::BTreeMap<String, OptionValue>,
) -> Option<KrishivError> {
    #[cfg(feature = "delta")]
    if crate::delta::names_change_range(options.keys())
        && !matches!(crate::delta::reads_change_feed(options), Ok(false))
    {
        return Some(unsupported("a change data feed read of a view"));
    }
    #[cfg(not(feature = "delta"))]
    let _ = options;
    None
}

/// `name` as Spark prints a relation: each part back-quoted, joined by dots.
pub(crate) fn relation_id(name: &[String]) -> String {
    name.iter()
        .map(|p| format!("`{}`", p.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}

/// `inputs` with their path placement confined by the server's roots and prefixes
/// (`krishiv.io.local.allowedRoots`, `krishiv.io.objectStore.allowedPrefixes`), as a declared
/// table's scan is: what a `CALL` procedure reads and deletes through (`name` is the procedure, for
/// the refusal).
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for a confinement setting that does not parse.
pub(crate) fn confined_inputs(
    mut inputs: ScanInputs,
    name: &[String],
) -> Result<ScanInputs, KrishivError> {
    inputs.paths = Arc::new(ConfinedPaths::new(
        Arc::clone(&inputs.paths),
        PathPrefixPolicy::from_config(&inputs.config, Arc::new(krishiv_plan::analyzer::AllowAll))?,
        name,
    ));
    Ok(inputs)
}

/// A path placement that refuses every location outside the server's confinement (module docs).
pub(crate) struct ConfinedPaths {
    inner: Arc<dyn PathLocator>,
    policy: PathPrefixPolicy,
    catalog: String,
    relation: String,
}

impl std::fmt::Debug for ConfinedPaths {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfinedPaths")
            .field("inner", &self.inner)
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

impl ConfinedPaths {
    /// `inner`, confined by `policy`'s roots and prefixes, for the table the scan names `name`.
    pub(crate) fn new(
        inner: Arc<dyn PathLocator>,
        policy: PathPrefixPolicy,
        name: &[String],
    ) -> Self {
        let quote = |p: &String| format!("`{}`", p.replace('`', "``"));
        Self {
            inner,
            policy,
            catalog: name.first().map(quote).unwrap_or_default(),
            relation: name.iter().map(quote).collect::<Vec<_>>().join("."),
        }
    }

    fn refused(&self) -> KrishivError {
        tracing::warn!(
            target: "krishiv::catalog",
            catalog = self.catalog.as_str(),
            table = self.relation.as_str(),
            rule = OUTSIDE,
            "a catalog's table reads a location outside the server's confinement"
        );
        KrishivCatalogLocationRefused {
            catalog: self.catalog.clone(),
            relation_name: self.relation.clone(),
            rule: OUTSIDE.to_owned(),
        }
        .into()
    }
}

impl PathLocator for ConfinedPaths {
    fn locate(&self, path: &str) -> Result<LocatedPath, KrishivError> {
        // An object-store URL is checked as written, before any store is built for it; anything
        // else (a local path) by the form the store reads it as.
        let object = path
            .split_once("://")
            .is_some_and(|(scheme, _)| !scheme.eq_ignore_ascii_case("file"));
        if object && !self.policy.allows(&OptionValue::Plain(path.to_owned())) {
            return Err(self.refused());
        }
        let at = self.inner.locate(path)?;
        if !object && !self.policy.allows(&OptionValue::Plain(at.display.clone())) {
            return Err(self.refused());
        }
        Ok(at)
    }
}

impl QueryCatalog {
    /// The refusal of a scan of `name` in a declared catalog whose table this query has no
    /// provider for (a catalog that resolves names only), not failed as an internal error. `None`
    /// when `name` is no declared catalog's.
    pub(super) fn declared_read(&self, name: &[String]) -> Option<KrishivError> {
        let catalog = match name {
            [c, _, _, ..] if self.system.catalogs.catalog(c).is_some() => c.clone(),
            [_] | [_, _]
                if !self.catalog.eq_ignore_ascii_case(CATALOG)
                    && !crate::system::is_system(&self.catalog) =>
            {
                self.catalog.clone()
            }
            _ => return None,
        };
        Some(self.declared_refusal(&[catalog], ""))
    }

    /// `KRISHIV_UNSUPPORTED_FEATURE` for reading the tables of the catalog `name` names (its
    /// first part), `place` appended (` in a distributed stage`).
    pub(super) fn declared_refusal(&self, name: &[String], place: &str) -> KrishivError {
        let catalog = name.first().map_or("", String::as_str);
        unsupported(&format!(
            "reading the tables of the declared catalog `{}`{place}",
            catalog.replace('`', "``")
        ))
    }
}
