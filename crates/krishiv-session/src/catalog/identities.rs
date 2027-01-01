// SPDX-License-Identifier: Apache-2.0

//! Which table and version each scan of a plan reads, for the `reads` of the query's `finished` event.

use std::sync::{Arc, PoisonError};

use krishiv_common::secret::OptionValue;
use krishiv_exec::planner::TableIdentity;
use krishiv_plan::analyzer::{Securable, TableIdent};
use krishiv_plan::{LogicalPlan, ReadSource, Scan};

use super::file_tables::reference_key;
use super::scans::collect_scans;
use super::{QueryCatalog, TempTable};
use crate::cache::is_cache_name;
use crate::events::ReadIdentity;

impl QueryCatalog {
    /// The identities of the tables `plan` (subqueries included) scans, of those that have one. Call it once the
    /// tables are open. It only looks: nothing is opened, leased or marked as scanned, and a scan
    /// that cannot be resolved has no identity here (planning reports its error).
    pub(crate) fn read_identities(&self, plan: &LogicalPlan) -> Vec<ReadIdentity> {
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        let mut out: Vec<ReadIdentity> = Vec::new();
        let mut add = |i: ReadIdentity| {
            if !out.contains(&i) {
                out.push(i);
            }
        };
        for scan in scans {
            match &scan.source {
                ReadSource::Table { name, .. } => {
                    if let [hidden] = name.as_slice()
                        && is_cache_name(hidden)
                    {
                        self.cached_identities(hidden)
                            .iter()
                            .cloned()
                            .for_each(&mut add);
                    } else if let Some(ident) = securable_ident(name)
                        && let Some(table) = self.table_identity(scan, name)
                    {
                        add(ReadIdentity::new(&Securable::Table(ident), table));
                    }
                }
                ReadSource::Files { paths, .. } => {
                    if let Some(table) = self.path_identity(&scan.source) {
                        for p in paths {
                            add(ReadIdentity::new(
                                &Securable::Path(p.clone()),
                                table.clone(),
                            ));
                        }
                    }
                }
                _ => {}
            }
        }
        out
    }

    /// What filled the snapshot the hidden `name` reads: the one this query pinned, else the cache's.
    fn cached_identities(&self, name: &str) -> Arc<[ReadIdentity]> {
        let pinned = self
            .pinned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .map(|p| Arc::clone(&p.reads));
        pinned.unwrap_or_else(|| self.cache.reads_of(name))
    }

    fn table_identity(&self, scan: &Scan, name: &[String]) -> Option<TableIdentity> {
        if crate::system::is_system_table(name) {
            return None;
        }
        if let Some(provider) = crate::catalog_registry::DeclaredKey::of_scan(scan)
            .and_then(|key| self.declared_provider(&key))
        {
            return provider.identity();
        }
        let ReadSource::Table {
            options,
            time_travel,
            ..
        } = &scan.source
        else {
            return None;
        };
        let (key, table) = self.entry_of(name)?;
        match &*table {
            TempTable::Provider { table, .. } => table.identity(),
            TempTable::Files {
                known,
                permanent,
                source,
                ..
            } => {
                let (_, effective) = reference_key(
                    key,
                    *known,
                    *permanent,
                    source,
                    options,
                    time_travel.as_ref(),
                );
                self.path_identity(&effective)
                    .or_else(|| files_location(&effective))
            }
            _ => None,
        }
    }

    /// Where the table a plan writes is, for the lineage of its write; it only looks, as [`Self::read_identities`].
    /// A Delta table need not exist yet: the write may be creating it.
    pub(crate) fn write_location(&self, target: &Scan) -> Option<String> {
        if let ReadSource::Table { name, .. } = &target.source
            && let Some(table) = self.table_identity(target, name)
        {
            return table.location;
        }
        #[cfg(feature = "delta")]
        {
            self.delta_root(target)?.ok()
        }
        #[cfg(not(feature = "delta"))]
        {
            None
        }
    }

    /// The identity of the Delta table `source` reads; other files have none.
    #[cfg(feature = "delta")]
    fn path_identity(&self, source: &ReadSource) -> Option<TableIdentity> {
        if !crate::delta::is_delta(source) {
            return None;
        }
        self.delta.provider(source).ok()?.identity()
    }

    #[cfg(not(feature = "delta"))]
    #[expect(clippy::unused_self, reason = "the same signature as with `delta`")]
    fn path_identity(&self, _: &ReadSource) -> Option<TableIdentity> {
        None
    }
}

/// Where a table over one path of plain files is, for lineage and audit. It has no version to report, and
/// a table over several paths has no one location.
fn files_location(source: &ReadSource) -> Option<TableIdentity> {
    let ReadSource::Files { paths, .. } = source else {
        return None;
    };
    // A path held as a secret is left out.
    let [OptionValue::Plain(path)] = paths.as_slice() else {
        return None;
    };
    let mut identity = TableIdentity::default();
    identity.location = Some(krishiv_common::redact::redact(path).into_owned());
    Some(identity)
}

/// The name a scan of `parts` was authorized under: the analyzer's own `securable_ident`, which names a
/// temporary table shadowing a stored one in `default`.
fn securable_ident(parts: &[String]) -> Option<TableIdent> {
    let [catalog, namespace @ .., name] = parts else {
        return None;
    };
    let shadowing = catalog == super::CATALOG
        && matches!(namespace, [n] if n == krishiv_plan::SHADOWING_TEMPORARY_NAMESPACE);
    Some(TableIdent {
        catalog: catalog.clone(),
        namespace: if shadowing {
            vec!["default".to_owned()]
        } else {
            namespace.to_vec()
        },
        name: name.clone(),
    })
}
