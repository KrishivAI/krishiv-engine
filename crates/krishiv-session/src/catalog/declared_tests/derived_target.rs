// SPDX-License-Identifier: Apache-2.0
//! A write whose target resolves to a metadata table, `db.t.files` of `db.t`: the privilege on `db.t` is asked before
//! the refusal that names it. The writer loads its target again after the statement was authorized, so the name can
//! have been a table of its own until then.

use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableIdent, TableMeta};
use krishiv_plan::{Canonical, TableRead};

use super::{Lake, grants_session};
use crate::EngineRuntime;
use crate::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use crate::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup,
};

/// [`Lake`], whose `db.t.files` is the metadata table of `db.t`.
#[derive(Debug, Default)]
struct Derived(Lake);

fn base(id: &TableIdent) -> Option<TableIdent> {
    (id.namespace == ["db", "t"] && id.name == "files").then(|| TableIdent {
        catalog: id.catalog.clone(),
        namespace: vec!["db".to_owned()],
        name: "t".to_owned(),
    })
}

impl CallerCatalog for Derived {
    fn base_tables(&self, id: &TableIdent) -> Vec<TableIdent> {
        base(id).into_iter().collect()
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            let Some(of) = base(id) else {
                return self.0.load_table(caller, id, read, form).await;
            };
            let meta = self.0.load_table(caller, &of, read, form).await?;
            Ok(meta.map(|meta| TableMeta {
                canonical: Canonical::Metadata {
                    table: id.name.clone(),
                    of: Box::new(Canonical::Current),
                },
                ..meta
            }))
        })
    }

    fn refresh<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        self.0.refresh(caller, id)
    }

    fn list_namespaces<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        self.0.list_namespaces(caller, parent)
    }

    fn list_tables<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        self.0.list_tables(caller, namespace)
    }
}

#[derive(Debug)]
struct Factory;

impl CatalogFactory for Factory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Ok(Arc::new(Derived::default()))
    }
}

#[test]
fn a_metadata_table_as_a_target_is_refused_after_the_privilege_on_its_table() {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(Factory))
        .setting("krishiv.catalog.lake.type", "memory");
    let rt = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let grants = crate::grants::Grants::new(Arc::new(crate::grants::MemoryGrantStore::new()));
    let files = ["lake", "db", "t", "files"].map(str::to_owned);
    let class = |admin: bool| {
        let s = grants_session(&rt, &grants, "ana", admin);
        let refused = block_on(s.declared_insert_target(&files)).unwrap_err();
        refused.error_class()
    };
    assert_eq!(class(false), ErrorClass::KrishivInsufficientPermissions);
    // Who may write `db.t` is told why the write cannot be done.
    assert_eq!(class(true), ErrorClass::UnsupportedFeatureTableOperation);
}
