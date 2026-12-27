// SPDX-License-Identifier: Apache-2.0
//! A table of a declared catalog that the catalog marks as Lance (`table_type=lance` in Hive, AWS
//! Glue and Unity Catalog). The catalog gives the location; columns and rows come from the Lance
//! dataset there, opened once per query like any other Lance read.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::files::PathLocator;
#[cfg(feature = "lance")]
use krishiv_plan::analyzer::TableIdent;
use krishiv_plan::analyzer::TableMeta;

use super::LanceReads;
use crate::catalog_registry::LoadedDeclared;

/// A name as Spark prints it: in back quotes.
fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// `e` from opening a catalog's table, or, when nothing is at its location, a failure that names the
/// table: the location is the catalog's, not something the query named.
#[cfg(feature = "lance")]
pub(crate) fn missing_table(e: KrishivError, table: &TableIdent) -> KrishivError {
    use krishiv_common::error::{ErrorClass, KrishivCatalogFailure};
    if e.error_class() != ErrorClass::PathNotFound {
        return e;
    }
    KrishivCatalogFailure {
        catalog: quoted(&table.catalog),
        relation_name: table.to_string(),
        reason: "no Lance table at the table's location".to_owned(),
    }
    .into()
}

/// The Lance table at `location`, registered in a catalog as `meta`: its columns are the
/// dataset's. `paths` is the catalog's own path placement (confined in server mode, ADR 0046), so
/// a location it refuses is never opened.
///
/// # Errors
/// `KRISHIV_CATALOG_LOCATION_REFUSED`; `KRISHIV_CATALOG_FAILURE` when no Lance table is at the
/// location; a failure to open it.
#[cfg(feature = "lance")]
pub(crate) async fn load(
    lance: &Arc<LanceReads>,
    paths: &dyn PathLocator,
    mut meta: TableMeta,
    location: &str,
) -> Result<LoadedDeclared, KrishivError> {
    use krishiv_common::secret::OptionValue;
    use krishiv_plan::ReadSource;

    paths.locate(location)?;
    let source = ReadSource::files(
        super::LANCE,
        vec![OptionValue::from_user("path", location)],
        std::collections::BTreeMap::new(),
    );
    meta.columns = lance
        .columns(&source)
        .await
        .map_err(|e| missing_table(e, &meta.ident))?;
    meta.file_metadata = krishiv_plan::analyzer::FileMetadata::Lance;
    let table = open::LanceDeclared {
        relation: meta.ident.to_string(),
        source,
        lance: Arc::clone(lance),
    };
    Ok(LoadedDeclared::new(meta, Some(Arc::new(table))))
}

/// The refusal of a table marked as Lance by a build without a Lance reader.
///
/// # Errors
/// `KRISHIV_CATALOG_TABLE_UNSUPPORTED`, always.
#[cfg(not(feature = "lance"))]
pub(crate) fn load(
    _: &Arc<LanceReads>,
    _: &dyn PathLocator,
    meta: TableMeta,
    _: &str,
) -> std::future::Ready<Result<LoadedDeclared, KrishivError>> {
    let TableMeta { ident, .. } = meta;
    std::future::ready(Err(krishiv_common::error::KrishivCatalogTableUnsupported {
        catalog: quoted(&ident.catalog),
        relation_name: ident.to_string(),
        feature: "the table property `table_type=lance` (a Lance table; this build has no Lance \
                  reader)"
            .to_owned(),
    }
    .into()))
}

#[cfg(feature = "lance")]
mod open {
    use std::fmt;
    use std::sync::Arc;

    use futures::FutureExt as _;
    use futures::future::BoxFuture;
    use krishiv_common::error::KrishivError;
    use krishiv_exec::planner::TableProvider;
    use krishiv_plan::ReadSource;

    use crate::catalog_registry::{DeclaredTable, ScanInputs};
    use crate::lance::LanceReads;

    /// What a scan of the table opens: the dataset [`super::load`] opened for the query.
    pub(super) struct LanceDeclared {
        /// The quoted name, for refusals.
        pub(super) relation: String,
        pub(super) source: ReadSource,
        pub(super) lance: Arc<LanceReads>,
    }

    impl fmt::Debug for LanceDeclared {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("LanceDeclared")
                .field("relation", &self.relation)
                .finish_non_exhaustive()
        }
    }

    impl DeclaredTable for LanceDeclared {
        fn open(
            self: Arc<Self>,
            _: ScanInputs,
        ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
            async move { self.lance.provider(&self.source) }.boxed()
        }

        fn open_for_write(
            self: Arc<Self>,
            _: ScanInputs,
        ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
            let refused =
                crate::table_commands::lance_write_refused(self.relation.clone(), "writing");
            async move { Err(refused) }.boxed()
        }
    }
}
