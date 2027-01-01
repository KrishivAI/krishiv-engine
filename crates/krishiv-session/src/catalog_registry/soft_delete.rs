// SPDX-License-Identifier: Apache-2.0
//! `SHOW DROPPED` and `UNDROP` of a declared catalog, for the caller of the query.

use super::*;

/// The refusal of a declared catalog that keeps no dropped objects.
fn no_soft_delete(catalog: &str, statement: String) -> KrishivError {
    krishiv_common::error::KrishivCatalogSoftDeleteUnsupported {
        statement,
        catalog: catalog.to_owned(),
    }
    .into()
}

impl CatalogSoftDelete for DeclaredCatalog {
    fn list_dropped<'a>(
        &'a self,
        kind: DroppedKind,
        scope: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<DroppedObject>, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_soft_delete() {
                Some(sd) => sd.list_dropped(&self.1, kind, scope).await,
                None => Err(no_soft_delete(
                    &self.0.decl.name,
                    format!("SHOW {}S DROPPED", kind_word(kind)),
                )),
            }
        })
    }

    fn undrop<'a>(
        &'a self,
        kind: DroppedKind,
        name: &'a [String],
        id: Option<&'a str>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_soft_delete() {
                Some(sd) => sd.undrop(&self.1, kind, name, id).await,
                None => Err(no_soft_delete(
                    &self.0.decl.name,
                    format!("UNDROP {}", kind_word(kind)),
                )),
            }
        })
    }
}

fn kind_word(kind: DroppedKind) -> &'static str {
    match kind {
        DroppedKind::Table => "TABLE",
        DroppedKind::Schema => "SCHEMA",
        DroppedKind::Catalog => "CATALOG",
    }
}
