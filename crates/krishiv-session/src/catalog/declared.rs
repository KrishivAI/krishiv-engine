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
use krishiv_plan::{LogicalPlan, ReadSource, TableVersion, TableVersionSpec, TimeTravelOption};

use super::scans::collect_scans;
use super::{CATALOG, QueryCatalog, run_on, unsupported};
use crate::access::PathPrefixPolicy;
use crate::catalog_registry::{DeclaredKey, QueryInputs, ScanInputs};

/// The rule a confined location breaks, as the error names it.
const OUTSIDE: &str = "outside the allowed roots and prefixes";

impl QueryCatalog {
    /// The key of a scan of `name` at `version`.
    fn declared_key(name: &[String], version: Option<TableVersion>) -> DeclaredKey {
        (name.to_vec(), version)
    }

    /// What this query loaded from declared catalogs.
    pub(crate) fn declared_loads(&self) -> &Arc<crate::catalog_registry::DeclaredLoads> {
        self.system.catalogs.loads()
    }

    /// Whether a scan of `name` at `version` reads a declared catalog's table.
    pub(super) fn is_declared_scan(&self, name: &[String], version: Option<TableVersion>) -> bool {
        self.system
            .catalogs
            .loads()
            .loaded(&Self::declared_key(name, version))
            .is_some()
    }

    /// The declared catalog `name` as this query's principal sees it; `None` for a hidden or
    /// undeclared name.
    pub(crate) fn declared_catalog(
        &self,
        name: &str,
    ) -> Option<Arc<dyn krishiv_plan::analyzer::Catalog>> {
        self.system.catalogs.catalog(name)
    }

    /// The provider opened for a scan of `name` at `version`.
    pub(crate) fn declared_provider(
        &self,
        name: &[String],
        version: Option<TableVersion>,
    ) -> Option<Arc<dyn TableProvider>> {
        self.system
            .catalogs
            .loads()
            .opened(&Self::declared_key(name, version))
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
            let ReadSource::Table {
                time_travel: _,
                name,
                options,
            } = &scan.source
            else {
                continue;
            };
            self.open_declared_table(name, scan.version, options)
                .await?;
        }
        Ok(())
    }

    /// Opens the declared table this query loaded as `name` at `version` as the target of a
    /// write ([`DeclaredTable::open_for_write`]), in place of a provider a scan of it opened
    /// before (`INSERT INTO t SELECT * FROM t`); the other tables of the query keep theirs.
    ///
    /// # Errors
    /// As [`Self::open_declared`], and a refusal to write the table.
    pub(crate) async fn open_write_target(
        &self,
        name: &[String],
        version: Option<TableVersion>,
    ) -> Result<(), KrishivError> {
        self.open_declared_as(name, version, &std::collections::BTreeMap::new(), true)
            .await
    }

    /// Opens the declared table this query loaded as `name` at `version` (a scan of it reads
    /// with `options`), unless it is open already; a name this query loaded from no declared
    /// catalog is left alone. A write into the table opens its target so too (W1 step 2).
    ///
    /// # Errors
    /// As [`Self::open_declared`].
    pub(crate) async fn open_declared_table(
        &self,
        name: &[String],
        version: Option<TableVersion>,
        options: &std::collections::BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        self.open_declared_as(name, version, options, false).await
    }

    async fn open_declared_as(
        &self,
        name: &[String],
        version: Option<TableVersion>,
        options: &std::collections::BTreeMap<String, OptionValue>,
        target: bool,
    ) -> Result<(), KrishivError> {
        let loads = Arc::clone(self.system.catalogs.loads());
        let key = Self::declared_key(name, version);
        if loads.loaded(&key).is_some() {
            refuse_snapshot_options(name, options)?;
        }
        if !target && loads.opened(&key).is_some() {
            return Ok(());
        }
        let (Some(table), Some(query)) = (loads.loaded(&key), loads.inputs()) else {
            return Ok(());
        };
        let inputs = scan_inputs(query, name)?;
        let opened = if target || query.write {
            table.open_for_write(inputs)
        } else {
            table.open(inputs)
        };
        let provider = run_on(&self.scans.runtime, opened).await?;
        loads.put_opened(key, provider);
        Ok(())
    }

    /// The declared table this query loaded as `name`, opened as the target of a streaming query;
    /// `None` for a table that takes none.
    ///
    /// # Errors
    /// As [`Self::open_write_target`].
    #[cfg(feature = "streaming")]
    pub(crate) async fn open_stream_target(
        &self,
        name: &[String],
        version: Option<TableVersion>,
    ) -> Result<Option<Arc<dyn crate::stream_target::StreamTarget>>, KrishivError> {
        let loads = self.system.catalogs.loads();
        let key = Self::declared_key(name, version);
        let (Some(table), Some(query)) = (loads.loaded(&key), loads.inputs()) else {
            return Ok(None);
        };
        let opened = table.open_stream_target(scan_inputs(query, name)?);
        run_on(&self.scans.runtime, opened).await
    }

    /// The properties of the declared table this query loaded as `name`; `None` for a table no scan opens.
    #[cfg(feature = "streaming")]
    pub(crate) fn declared_properties(
        &self,
        name: &[String],
        version: Option<TableVersion>,
    ) -> Option<std::collections::BTreeMap<String, String>> {
        let table = self
            .declared_loads()
            .loaded(&Self::declared_key(name, version))?;
        Some(table.properties())
    }
}

/// What the declared table `name` is opened with: `query`'s inputs, confined in server mode.
fn scan_inputs(query: &QueryInputs, name: &[String]) -> Result<ScanInputs, KrishivError> {
    let mut inputs = query.inputs.clone();
    if query.confine {
        inputs.paths = Arc::new(ConfinedPaths::new(
            Arc::clone(&inputs.paths),
            PathPrefixPolicy::from_config(
                &inputs.config,
                Arc::new(krishiv_plan::analyzer::AllowAll),
            )?,
            name,
        ));
    }
    Ok(inputs)
}

/// Iceberg's read options that choose a snapshot other than the current one or an incremental
/// range, or an internal task set that chooses the files (`SparkReadOptions`; keys are case-insensitive there). A declared table reads only its
/// current snapshot until time travel lands (design `0.4-iceberg-branches-tags` I1), so each is
/// refused rather than ignored.
const SNAPSHOT_OPTIONS: &[&str] = &[
    "snapshot-id",
    "as-of-timestamp",
    "branch",
    "tag",
    "start-snapshot-id",
    "end-snapshot-id",
    "start-timestamp",
    "end-timestamp",
    "scan-task-set-id",
];

/// Refuses a read of the declared table `name` with an option that would choose another snapshot
/// (above): reading the current one instead would return the wrong rows.
///
/// # Errors
/// `UNSUPPORTED_FEATURE.TIME_TRAVEL` naming the table for `versionAsOf` / `timestampAsOf`;
/// `KRISHIV_UNSUPPORTED_FEATURE` naming the option for Iceberg's own.
pub(super) fn refuse_snapshot_options(
    name: &[String],
    options: &std::collections::BTreeMap<String, OptionValue>,
) -> Result<(), KrishivError> {
    // Spark's time-travel read options (`DataFrameReader.option`, `WITH (...)`), refused as
    // Spark's `V2SessionCatalog.failTimeTravel` refuses the clause on a table that cannot travel.
    // The refusal reads no value, so the timestamp is cast in UTC here; the session zone comes
    // with the reads that use it (I1, D1.3).
    if TableVersionSpec::from_reader_options(options, |t| timestamp_micros(t, None)).is_some() {
        return Err(krishiv_common::error::UnsupportedFeatureTimeTravel {
            relation_id: relation_id(name),
        }
        .into());
    }
    for key in options.keys() {
        let lower = key.to_ascii_lowercase();
        if SNAPSHOT_OPTIONS.contains(&lower.as_str()) {
            return Err(unsupported(&format!(
                "the Iceberg read option {key} on {} (only the current snapshot is read)",
                relation_id(name)
            )));
        }
    }
    Ok(())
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
        TimeTravelOption::InvalidTimestamp(t) => {
            krishiv_common::error::InvalidTimeTravelTimestampExprOption {
                expr: format!("'{}'", t.replace('\\', "\\\\").replace('\'', "\\'")),
            }
            .into()
        }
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
