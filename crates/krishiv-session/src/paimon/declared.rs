// SPDX-License-Identifier: Apache-2.0
//! A declared Paimon warehouse's table ([`LoadedDeclared::paimon`]): opened by its folder, like a read by path.

use std::sync::Arc;

#[cfg(feature = "paimon")]
use std::collections::BTreeMap;

#[cfg(feature = "paimon")]
use krishiv_common::error::ErrorClass;
use krishiv_common::error::KrishivError;
#[cfg(feature = "paimon")]
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::PathLocator;
use krishiv_plan::analyzer::TableMeta;
#[cfg(feature = "paimon")]
use krishiv_plan::{ReadSource, analyzer::TableIdent};

use super::PaimonReads;
use crate::catalog_registry::LoadedDeclared;

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// The catalog lists the table but its folder holds none: the catalog's fault, not a missing path of the caller.
#[cfg(feature = "paimon")]
fn missing_table(error: KrishivError, table: &TableIdent) -> KrishivError {
    if error.error_class() != ErrorClass::PathNotFound {
        return error;
    }
    krishiv_common::error::KrishivCatalogFailure {
        catalog: quoted(&table.catalog),
        relation_name: table.to_string(),
        reason: "no Paimon table at the table's location".to_owned(),
    }
    .into()
}

/// The table at `location`, with the columns its newest schema gives.
#[cfg(feature = "paimon")]
pub(crate) async fn load(
    paimon: &Arc<PaimonReads>,
    paths: &dyn PathLocator,
    mut meta: TableMeta,
    location: &str,
) -> Result<LoadedDeclared, KrishivError> {
    paths.locate(location)?;
    let source = ReadSource::files(
        super::PAIMON,
        vec![OptionValue::from_user("path", location)],
        BTreeMap::new(),
    );
    meta.columns = paimon
        .columns(&source)
        .await
        .map_err(|e| missing_table(e, &meta.ident))?;
    let table = open::PaimonDeclared {
        relation: meta.ident.to_string(),
        source,
        paimon: Arc::clone(paimon),
    };
    Ok(LoadedDeclared::new(meta, Some(Arc::new(table))))
}

/// This build has no Paimon reader: the table is refused by name.
#[cfg(not(feature = "paimon"))]
#[expect(
    clippy::needless_pass_by_value,
    reason = "the same signature as the `load` of a build with the feature"
)]
pub(crate) fn load(
    _: &Arc<PaimonReads>,
    _: &dyn PathLocator,
    meta: TableMeta,
    _: &str,
) -> std::future::Ready<Result<LoadedDeclared, KrishivError>> {
    std::future::ready(Err(krishiv_common::error::KrishivCatalogTableUnsupported {
        catalog: quoted(&meta.ident.catalog),
        relation_name: meta.ident.to_string(),
        feature: "a Paimon table (this build has no Paimon reader)".to_owned(),
    }
    .into()))
}

#[cfg(feature = "paimon")]
mod open {
    use std::{fmt, sync::Arc};

    use futures::{FutureExt as _, future::BoxFuture};
    use krishiv_common::error::KrishivError;
    use krishiv_exec::planner::TableProvider;
    use krishiv_plan::ReadSource;

    use crate::{
        catalog_registry::{DeclaredTable, ScanInputs},
        paimon::PaimonReads,
    };

    /// A table of a declared warehouse. Writes go through the same provider (`open_for_write` calls `open`).
    pub(super) struct PaimonDeclared {
        pub(super) relation: String,
        pub(super) source: ReadSource,
        pub(super) paimon: Arc<PaimonReads>,
    }

    impl fmt::Debug for PaimonDeclared {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("PaimonDeclared")
                .field("relation", &self.relation)
                .finish_non_exhaustive()
        }
    }

    impl DeclaredTable for PaimonDeclared {
        fn open(
            self: Arc<Self>,
            _: ScanInputs,
        ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
            async move { self.paimon.provider(&self.source) }.boxed()
        }
    }
}
