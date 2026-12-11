// SPDX-License-Identifier: Apache-2.0
//! `UNDROP` and `SHOW .. DROPPED` on a catalog without soft delete answer
//! `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED` naming the catalog, not a parse error.
#![cfg(test)]

use std::sync::Arc;
use std::sync::Mutex;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{
    BoxFuture, Catalog, CatalogSoftDelete, DroppedKind, DroppedObject, NameForm, TableIdent,
    TableMeta,
};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogDeps, CatalogFactory, CatalogSetup, ServerIdentity,
};
use krishiv_session::{EngineRuntime, Session};

fn refusal(s: &Session, sql: &str) -> krishiv_common::error::KrishivError {
    match block_on(s.sql(sql)) {
        Ok(_) => panic!("{sql} ran"),
        Err(e) => e,
    }
}

#[test]
fn a_catalog_without_soft_delete_refuses_by_class() {
    let s = Session::new().unwrap();
    for (sql, catalog, statement) in [
        ("UNDROP TABLE t", "spark_catalog", "UNDROP TABLE"),
        ("UNDROP TABLE main.s.t WITH ID 'x'", "main", "UNDROP TABLE"),
        ("UNDROP SCHEMA main.s", "main", "UNDROP SCHEMA"),
        ("UNDROP CATALOG main", "main", "UNDROP CATALOG"),
        (
            "SHOW TABLES DROPPED IN main.s",
            "main",
            "SHOW TABLES DROPPED",
        ),
        (
            "SHOW SCHEMAS DROPPED IN main",
            "main",
            "SHOW SCHEMAS DROPPED",
        ),
        (
            "SHOW CATALOGS DROPPED",
            "spark_catalog",
            "SHOW CATALOGS DROPPED",
        ),
    ] {
        let e = refusal(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogSoftDeleteUnsupported,
            "{sql}: {e}"
        );
        let msg = e.to_string();
        assert!(
            msg.contains(catalog) && msg.contains(statement),
            "{sql}: {msg}"
        );
    }
}

/// One `undrop` call: the kind, the name and the id.
type Undropped = (DroppedKind, Vec<String>, Option<String>);

/// A catalog that keeps what was dropped: one table, `s.t`, dropped at 2026-12-11 12:00:00 UTC.
#[derive(Debug, Default)]
struct Bin {
    dropped: Mutex<Vec<DroppedObject>>,
    undropped: Mutex<Vec<Undropped>>,
}

impl Catalog for Bin {
    fn name(&self) -> &str {
        "bin"
    }

    fn epoch(&self) -> u64 {
        self.undropped.lock().unwrap().len() as u64
    }

    fn load_table<'a>(
        &'a self,
        _id: &'a TableIdent,
        _version: Option<TableVersion>,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async { Ok(None) })
    }

    fn as_soft_delete(&self) -> Option<&dyn CatalogSoftDelete> {
        Some(self)
    }
}

impl CatalogSoftDelete for Bin {
    fn list_dropped<'a>(
        &'a self,
        kind: DroppedKind,
        scope: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<DroppedObject>, KrishivError>> {
        Box::pin(async move {
            let all = self.dropped.lock().unwrap();
            Ok(all
                .iter()
                .filter(|o| o.kind == kind && o.name.starts_with(scope))
                .cloned()
                .collect())
        })
    }

    fn undrop<'a>(
        &'a self,
        kind: DroppedKind,
        name: &'a [String],
        id: Option<&'a str>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            self.undropped
                .lock()
                .unwrap()
                .push((kind, name.to_vec(), id.map(str::to_owned)));
            Ok(())
        })
    }
}

#[derive(Debug)]
struct BinFactory(Arc<Bin>);

impl CatalogFactory for BinFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let bin: Arc<dyn Catalog> = Arc::clone(&self.0) as Arc<dyn Catalog>;
        Ok(Arc::new(ServerIdentity(bin)))
    }
}

fn session_over(bin: Arc<Bin>) -> Session {
    let rt = EngineRuntime::builder()
        .catalogs(
            CatalogSetup::new(DeclMode::Embedded)
                .factory(Arc::new(BinFactory(bin)))
                .setting("krishiv.catalog.bin.type", "memory"),
        )
        .build()
        .unwrap();
    Session::builder().runtime(rt).build().unwrap()
}

#[test]
fn a_catalog_that_keeps_dropped_objects_lists_and_restores_them() {
    let bin = Arc::new(Bin::default());
    bin.dropped.lock().unwrap().push(DroppedObject {
        id: "d1".to_owned(),
        kind: DroppedKind::Table,
        name: vec!["s".to_owned(), "t".to_owned()],
        dropped_at_micros: 1_796_990_400_000_000,
        dropped_by: Some("ada".to_owned()),
    });
    let s = session_over(Arc::clone(&bin));

    let df = block_on(s.sql("SHOW TABLES DROPPED IN bin.s")).unwrap();
    let batches = block_on(df.collect()).unwrap();
    let b = &batches[0];
    let column = |name: &str| {
        arrow_cast::display::array_value_to_string(b.column_by_name(name).unwrap(), 0).unwrap()
    };
    assert_eq!(column("id"), "d1");
    assert_eq!(column("name"), "s.t");
    assert_eq!(column("kind"), "TABLE");
    assert_eq!(column("dropped_at"), "2026-12-11 12:00:00.000000");
    assert_eq!(column("dropped_by"), "ada");

    // Another schema lists nothing.
    let df = block_on(s.sql("SHOW TABLES DROPPED IN bin.other")).unwrap();
    assert!(
        block_on(df.collect())
            .unwrap()
            .iter()
            .all(|b| b.num_rows() == 0)
    );

    block_on(s.sql("UNDROP TABLE bin.s.t WITH ID 'd1'")).unwrap();
    assert_eq!(
        *bin.undropped.lock().unwrap(),
        [(
            DroppedKind::Table,
            vec!["s".to_owned(), "t".to_owned()],
            Some("d1".to_owned())
        )]
    );
}

#[test]
fn a_declared_catalog_without_soft_delete_refuses_by_class() {
    #[derive(Debug)]
    struct Plain;
    impl Catalog for Plain {
        fn name(&self) -> &str {
            "plain"
        }
        fn epoch(&self) -> u64 {
            0
        }
        fn load_table<'a>(
            &'a self,
            _id: &'a TableIdent,
            _version: Option<TableVersion>,
            _form: NameForm,
        ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
            Box::pin(async { Ok(None) })
        }
    }
    #[derive(Debug)]
    struct PlainFactory;
    impl CatalogFactory for PlainFactory {
        fn kind(&self) -> CatalogType {
            CatalogType::Memory
        }
        fn build(
            &self,
            _decl: &CatalogDecl,
            _deps: &CatalogDeps,
        ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
            Ok(Arc::new(ServerIdentity(Arc::new(Plain))))
        }
    }
    let rt = EngineRuntime::builder()
        .catalogs(
            CatalogSetup::new(DeclMode::Embedded)
                .factory(Arc::new(PlainFactory))
                .setting("krishiv.catalog.plain.type", "memory"),
        )
        .build()
        .unwrap();
    let s = Session::builder().runtime(rt).build().unwrap();
    for sql in ["UNDROP TABLE plain.s.t", "SHOW TABLES DROPPED IN plain.s"] {
        let e = refusal(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogSoftDeleteUnsupported,
            "{sql}: {e}"
        );
        assert!(e.to_string().contains("plain"), "{sql}: {e}");
    }
}
