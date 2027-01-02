// SPDX-License-Identifier: Apache-2.0
//! [`ServerIdentity`]: a catalog that answers every caller as the server; and which token a [`DeclaredView`] asks with.

use super::*;

/// A catalog that answers every caller as the server: any analyzer `Catalog` as a
/// [`CallerCatalog`] (a factory of a mode without delegation, a test).
pub struct ServerIdentity(pub Arc<dyn Catalog>);

impl fmt::Debug for ServerIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ServerIdentity")
            .field(&self.0.name())
            .finish()
    }
}

impl DeclaredView {
    /// Which user token this view's catalogs are asked with: a fingerprint, `None` without one.
    pub(crate) fn credential(&self) -> Option<[u8; 16]> {
        let credential = self.inbound.as_ref()?.credential.as_ref()?;
        Some(credential.token().fingerprint())
    }
}

impl ServerIdentity {
    /// The refusal of a soft-delete call on a catalog that keeps nothing (the session's guard on
    /// `as_soft_delete` makes it unreachable today; it stays an error, not a silent success).
    fn unsupported(&self, statement: &str) -> KrishivError {
        krishiv_common::error::KrishivCatalogSoftDeleteUnsupported {
            statement: statement.to_owned(),
            catalog: self.0.name().to_owned(),
        }
        .into()
    }
}

impl CallerSoftDelete for ServerIdentity {
    fn list_dropped<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        kind: DroppedKind,
        scope: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<DroppedObject>, KrishivError>> {
        match self.0.as_soft_delete() {
            Some(sd) => sd.list_dropped(kind, scope),
            None => Box::pin(std::future::ready(Err(self.unsupported("SHOW DROPPED")))),
        }
    }

    fn undrop<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        kind: DroppedKind,
        name: &'a [String],
        id: Option<&'a str>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        match self.0.as_soft_delete() {
            Some(sd) => sd.undrop(kind, name, id),
            None => Box::pin(std::future::ready(Err(self.unsupported("UNDROP")))),
        }
    }
}

impl CallerCatalog for ServerIdentity {
    fn as_sql_views(&self) -> Option<&dyn CallerSqlViews> {
        self.0.as_sql_views().map(|_| self as &dyn CallerSqlViews)
    }

    fn writes_views(&self) -> bool {
        self.0.as_write().is_some()
    }

    fn epoch(&self) -> u64 {
        self.0.epoch()
    }

    fn answers_hold_for(&self) -> Option<std::time::Duration> {
        self.0.answers_hold_for()
    }

    fn base_table(&self, id: &TableIdent) -> Option<TableIdent> {
        self.0.base_table(id)
    }

    fn as_soft_delete(&self) -> Option<&dyn CallerSoftDelete> {
        self.0
            .as_soft_delete()
            .map(|_| self as &dyn CallerSoftDelete)
    }

    fn as_views(&self) -> Option<&dyn CallerViews> {
        self.0.as_views().map(|_| self as &dyn CallerViews)
    }

    fn load_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        self.0.load_table(id, read, form)
    }
}
