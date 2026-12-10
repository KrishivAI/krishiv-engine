// SPDX-License-Identifier: Apache-2.0
//! `UNDROP TABLE|SCHEMA|CATALOG` and `SHOW TABLES|SCHEMAS|CATALOGS DROPPED` (Databricks SQL).
//!
//! The statements parse and are authorized like any other. No catalog Krishiv ships keeps dropped
//! objects, so each answers `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED` naming the catalog the name
//! resolves to; a catalog with soft delete (the platform catalog) takes these over once the
//! catalog interface has a hook for it.

use krishiv_common::error::{KrishivCatalogSoftDeleteUnsupported, KrishivError};
use krishiv_sql::ast::{DdlName, DroppedKind, ShowDropped, Undrop};

use crate::{DataFrame, Session};

/// The catalog a name of `kind` resolves to: its leading part when the name is qualified up to the
/// catalog, else `current`.
fn catalog_of(name: &DdlName, kind: DroppedKind, current: String) -> String {
    let DdlName::Parts(n) = name else {
        return current;
    };
    let depth = match kind {
        DroppedKind::Table => 3,
        DroppedKind::Schema => 2,
        DroppedKind::Catalog => 1,
    };
    match n.parts.as_slice() {
        [first, ..] if n.parts.len() == depth => first.value.clone(),
        _ => current,
    }
}

fn refusal(statement: String, catalog: String) -> KrishivError {
    KrishivCatalogSoftDeleteUnsupported { statement, catalog }.into()
}

impl Session {
    /// `UNDROP ..`.
    pub(crate) fn exec_undrop(&self, u: &Undrop) -> Result<DataFrame, KrishivError> {
        let current = self.state.catalog.current_catalog();
        Err(refusal(
            format!("UNDROP {}", u.kind.keyword()),
            catalog_of(&u.name, u.kind, current),
        ))
    }

    /// `SHOW .. DROPPED`.
    pub(crate) fn exec_show_dropped(&self, s: &ShowDropped) -> Result<DataFrame, KrishivError> {
        let current = self.state.catalog.current_catalog();
        let catalog = match &s.scope {
            // `IN schema` names `catalog.schema`, `IN catalog` a catalog.
            Some(scope) => {
                let scope_kind = match s.kind {
                    DroppedKind::Table => DroppedKind::Schema,
                    _ => DroppedKind::Catalog,
                };
                catalog_of(scope, scope_kind, current)
            }
            None => current,
        };
        Err(refusal(
            format!("SHOW {}S DROPPED", s.kind.keyword()),
            catalog,
        ))
    }
}
