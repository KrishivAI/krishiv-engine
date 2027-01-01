// SPDX-License-Identifier: Apache-2.0
//! A declared catalog's table of a registered [`TableFormat`](crate::table_format::TableFormat)
//! ([`LoadedDeclared::format`]): opened by its folder like a read by path, so its columns are the
//! table's own and the catalog keeps no copy of them.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::PathLocator;
use krishiv_exec::planner::TableProvider;
use krishiv_plan::ReadSource;
use krishiv_plan::analyzer::{TableIdent, TableMeta};

use crate::catalog_registry::{DeclaredTable, LoadedDeclared, ScanInputs};
use crate::table_format::{QueryFormats, TableFormatReads};

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// Replaces the refusal of a folder without a table by one that names the catalog's table.
fn missing_table(error: KrishivError, table: &TableIdent, title: &str) -> KrishivError {
    if error.error_class() != ErrorClass::PathNotFound {
        return error;
    }
    krishiv_common::error::KrishivCatalogFailure {
        catalog: quoted(&table.catalog),
        relation_name: table.to_string(),
        reason: format!("no {title} table at the table's location"),
    }
    .into()
}

/// `loaded` with a registered format's table opened; any other table as it is.
pub(crate) async fn resolve(
    formats: &Arc<QueryFormats>,
    paths: &dyn PathLocator,
    mut loaded: LoadedDeclared,
) -> Result<LoadedDeclared, KrishivError> {
    match loaded.format.take() {
        Some((name, location)) => {
            let read_only = loaded.read_only;
            load(formats, paths, loaded.meta, &name, &location, read_only).await
        }
        None => Ok(loaded),
    }
}

async fn load(
    formats: &Arc<QueryFormats>,
    paths: &dyn PathLocator,
    mut meta: TableMeta,
    name: &str,
    location: &str,
    read_only: bool,
) -> Result<LoadedDeclared, KrishivError> {
    let Some(format) = formats.get(name) else {
        return Err(krishiv_common::error::KrishivCatalogTableUnsupported {
            catalog: quoted(&meta.ident.catalog),
            relation_name: meta.ident.to_string(),
            feature: format!("a {name} table (no table format of that name is registered)"),
        }
        .into());
    };
    paths.locate(location)?;
    let source = ReadSource::files(
        format.name,
        vec![OptionValue::from_user("path", location)],
        BTreeMap::new(),
    );
    // With the lengths of `CHAR(n)` and `VARCHAR(n)`: the writes of the table check them.
    meta.columns = format
        .reads
        .target_columns(&source)
        .await
        .map_err(|e| missing_table(e, &meta.ident, format.title))?;
    let table = FormatTable {
        relation: meta.ident.to_string(),
        source,
        reads: Arc::clone(&format.reads),
        read_only,
    };
    Ok(LoadedDeclared::new(meta, Some(Arc::new(table))))
}

struct FormatTable {
    relation: String,
    source: ReadSource,
    reads: Arc<dyn TableFormatReads>,
    read_only: bool,
}

impl fmt::Debug for FormatTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FormatTable")
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

impl DeclaredTable for FormatTable {
    fn open(
        self: Arc<Self>,
        _: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        async move {
            if self.read_only {
                self.reads.read_only_provider(&self.source)
            } else {
                self.reads.provider(&self.source)
            }
        }
        .boxed()
    }
}
