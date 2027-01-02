// SPDX-License-Identifier: Apache-2.0
//! Reads of a declared catalog's table that the catalog marks as Lance, over a fake catalog that
//! gives only a location: with the feature `lance` the columns and rows are the dataset's, without
//! it the read is refused by name.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableColumn, TableIdent, TableKind, TableMeta};
use krishiv_types::DataType;

use crate::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use crate::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup, LoadedDeclared,
};
use crate::{EngineRuntime, Session};

/// Every table of `db` is a Lance table at this location; the catalog's own column is wrong on
/// purpose (metastores keep a placeholder there).
#[derive(Debug, Clone)]
struct Marked(String);

impl CallerCatalog for Marked {
    fn epoch(&self) -> u64 {
        0
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, read, form)
                .await?
                .map(|l| l.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        _read: TableRead,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            let meta = TableMeta {
                ident: TableIdent {
                    catalog: "lake".to_owned(),
                    ..id.clone()
                },
                columns: vec![TableColumn::new("placeholder", DataType::String, true)],
                pin: None,
                canonical: Default::default(),
                kind: TableKind::Table,
                file_metadata: Default::default(),
                column_comments: Default::default(),
            };
            Ok(Some(LoadedDeclared::lance(meta, self.0.clone())))
        })
    }

    fn refresh<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        _id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async { Ok(true) })
    }

    fn list_namespaces<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        _parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        Box::pin(async { Ok(Some(vec![vec!["db".to_owned()]])) })
    }

    fn list_tables<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        _namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        Box::pin(async { Ok(Some(vec!["t".to_owned()])) })
    }
}

impl CatalogFactory for Marked {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Ok(Arc::new(self.clone()))
    }
}

/// A session whose catalog `lake` holds Lance tables at `location`.
fn session(location: &Path) -> Session {
    let location = krishiv_exec::files::file_url(location);
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(Marked(location)))
        .setting("krishiv.catalog.lake.type", "memory");
    let rt = EngineRuntime::builder().catalogs(setup).build().unwrap();
    Session::builder().runtime(rt).build().unwrap()
}

/// The table `refs` that lance-spark 0.9.0 wrote; its latest version holds the id 2.
fn refs() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/lance-spark-0.9.0/refs")
        .canonicalize()
        .unwrap()
}

fn error(s: &Session, sql: &str) -> KrishivError {
    block_on(async { s.sql(sql).await?.collect().await })
        .map(|rows| format!("{sql}: {rows:?}"))
        .unwrap_err()
}

#[cfg(feature = "lance")]
#[test]
fn a_marked_table_has_the_datasets_columns_and_rows() {
    let s = session(&refs());
    for sql in [
        "SELECT * FROM lake.db.t",
        "SELECT id FROM lake.db.t WHERE id > 1",
        "SELECT a.id FROM lake.db.t a JOIN lake.db.t b ON a.id = b.id",
    ] {
        let batches = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                assert_eq!(b.schema().field(0).name(), "id", "{sql}");
                b.column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, [2], "{sql}");
    }
}

#[cfg(feature = "lance")]
#[test]
fn a_marked_table_exposes_lances_hidden_columns() {
    let s = session(&refs());
    let sql = "SELECT id, _rowid, _fragid FROM lake.db.t";
    let batches = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    assert_eq!(
        batches
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        1
    );
}

#[cfg(feature = "lance")]
#[test]
fn a_marked_table_without_a_dataset_is_the_catalogs_failure() {
    let dir = tempfile::tempdir().unwrap();
    let e = error(&session(dir.path()), "SELECT * FROM lake.db.t");
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{e}");
    assert!(
        e.to_string()
            .contains("no Lance table at the table's location"),
        "{e}"
    );
}

#[cfg(feature = "lance")]
#[test]
fn a_marked_table_takes_no_writes() {
    // A copy, so that a write that is not refused cannot change the fixture.
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("t");
    copy_dir(&refs(), &table);
    let s = session(&table);
    for sql in [
        "INSERT INTO lake.db.t VALUES (3)",
        "INSERT OVERWRITE lake.db.t VALUES (3)",
    ] {
        let e = error(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{sql}: {e}"
        );
    }
    let rows = block_on(async { s.sql("SELECT id FROM lake.db.t").await?.collect().await });
    assert_eq!(
        rows.unwrap()
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        1
    );
}

#[cfg(feature = "lance")]
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[cfg(not(feature = "lance"))]
#[test]
fn a_build_without_the_feature_refuses_a_marked_table_by_name() {
    let e = error(&session(&refs()), "SELECT * FROM lake.db.t");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{e}"
    );
    assert!(
        e.to_string().contains("this build has no Lance reader"),
        "{e}"
    );
}
