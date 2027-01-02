// SPDX-License-Identifier: Apache-2.0
//! `CREATE|ALTER|DROP SCHEMA` and `CREATE|DROP TABLE` against a declared catalog with a fake write half:
//! what reaches the writer, which failures `IF [NOT] EXISTS` absorbs, and what is refused before
//! or instead of a call.

use std::sync::{Arc, Mutex, PoisonError};

use futures::executor::block_on;
use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, SchemaAlreadyExists, SchemaNotFound,
    UnsupportedFeatureCatalogOperation,
};
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{
    BoxFuture, CreateMode, NameForm, NamespaceChange, NamespaceInfo, TableColumn, TableIdent,
    TableInfo, TableKind, TableMeta,
};
use krishiv_types::DataType;

use super::{Lake, error_class, grants_session, session, strings};
use crate::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use crate::catalog_registry::{
    CallerCatalog, CallerWrite, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup,
};
use crate::{EngineRuntime, Session};

/// A catalog that logs each write call: the calls, the created columns, and the tables that load
/// (`db.a`; a rename moves them). `taken` exists already, `gone` does not, and `fixed` cannot be
/// altered.
#[derive(Debug, Default)]
struct Writer(Mutex<Vec<String>>, Mutex<Vec<String>>, Mutex<Vec<String>>);

impl Writer {
    fn log(&self, line: String) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(line);
    }

    /// The columns of each created table: name, nullability and type, nested fields included.
    fn columns(&self) -> Vec<String> {
        std::mem::take(&mut *self.1.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn tables(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        self.2.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl CallerWrite for Writer {
    fn create_namespace<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
        info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.log(format!("create schema {namespace:?} {:?}", info.comment));
        let taken = namespace == ["taken"];
        Box::pin(async move {
            if taken {
                return Err(SchemaAlreadyExists {
                    schema_name: "`taken`".to_owned(),
                }
                .into());
            }
            Ok(())
        })
    }

    fn drop_namespace<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
        cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.log(format!("drop schema {namespace:?} cascade={cascade}"));
        let gone = namespace == ["gone"];
        Box::pin(async move {
            if gone {
                return Err(SchemaNotFound {
                    schema_name: "`gone`".to_owned(),
                }
                .into());
            }
            Ok(())
        })
    }

    fn alter_namespace<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
        changes: &'a [NamespaceChange],
    ) -> Option<BoxFuture<'a, Result<(), KrishivError>>> {
        if namespace == ["fixed"] {
            return None;
        }
        for change in changes {
            self.log(format!("alter schema {namespace:?} {change:?}"));
        }
        let gone = namespace == ["gone"];
        Some(Box::pin(async move {
            if gone {
                return Err(SchemaNotFound {
                    schema_name: "`gone`".to_owned(),
                }
                .into());
            }
            Ok(())
        }))
    }

    fn create_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        let provider = info.properties.get("provider").cloned();
        for c in &info.columns {
            self.1
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(format!(
                    "{} nullable={} {:?}",
                    c.name, c.nullable, c.data_type
                ));
        }
        if !info.partition_columns.is_empty() {
            self.log(format!("partitioned by {:?}", info.partition_columns));
        }
        self.log(format!(
            "create table {} {provider:?} {mode:?}",
            info.ident.name
        ));
        Box::pin(async { Ok(true) })
    }

    fn drop_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        self.log(format!("drop table {} purge={purge}", id.name));
        let found = id.name != "gone";
        Box::pin(async move { Ok(found) })
    }

    fn rename_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.log(format!(
            "rename {:?} {} to {:?} {}",
            from.namespace, from.name, to.namespace, to.name
        ));
        for t in self.tables().iter_mut() {
            if *t == dotted(from) {
                *t = dotted(to);
            }
        }
        Box::pin(async { Ok(()) })
    }
}

/// `namespace.name`.
fn dotted(id: &TableIdent) -> String {
    format!("{}.{}", id.namespace.join("."), id.name)
}

impl CallerCatalog for Writer {
    fn as_write(&self) -> Option<&dyn CallerWrite> {
        Some(self)
    }

    fn epoch(&self) -> u64 {
        0
    }

    fn load_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        _read: krishiv_plan::TableRead,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        let found = self.tables().contains(&dotted(id));
        let meta = found.then(|| TableMeta {
            ident: id.clone(),
            columns: vec![TableColumn::new("x", DataType::Integer, true)],
            pin: Some(TableVersion(1).into()),
            canonical: Default::default(),
            kind: TableKind::Table,
            file_metadata: Default::default(),
            column_comments: Default::default(),
            identity: None,
        });
        Box::pin(async move { Ok(meta) })
    }

    fn refresh<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        _id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async { Ok(false) })
    }

    fn list_namespaces<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        _parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        Box::pin(async { Ok(None) })
    }

    fn list_tables<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        _namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        Box::pin(async { Ok(None) })
    }
}

/// Builds the writer, or fails to build at all.
#[derive(Debug)]
struct Builds(Option<Arc<Writer>>);

impl CatalogFactory for Builds {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        match &self.0 {
            Some(w) => Ok(Arc::clone(w) as Arc<dyn CallerCatalog>),
            None => Err(crate::session::internal(
                "the secret does not resolve".to_owned(),
            )),
        }
    }
}

fn runtime(writer: Option<&Arc<Writer>>) -> Arc<EngineRuntime> {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(Builds(writer.map(Arc::clone))))
        .setting("krishiv.catalog.lake.type", "memory");
    EngineRuntime::builder().catalogs(setup).build().unwrap()
}

fn with(writer: Option<&Arc<Writer>>) -> Session {
    Session::builder().runtime(runtime(writer)).build().unwrap()
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(|_| ())
}

#[test]
fn schema_ddl_reaches_the_write_half() {
    let w = Arc::new(Writer::default());
    let s = with(Some(&w));
    run(&s, "CREATE SCHEMA lake.s COMMENT 'c'").unwrap();
    run(&s, "CREATE SCHEMA IF NOT EXISTS lake.taken").unwrap();
    let e = run(&s, "CREATE SCHEMA lake.taken").unwrap_err();
    assert_eq!(e.error_class().name(), "SCHEMA_ALREADY_EXISTS");
    run(&s, "DROP SCHEMA lake.s CASCADE").unwrap();
    run(&s, "DROP SCHEMA IF EXISTS lake.gone").unwrap();
    let e = run(&s, "DROP SCHEMA lake.gone").unwrap_err();
    assert_eq!(e.error_class().name(), "SCHEMA_NOT_FOUND");
    assert_eq!(
        w.take(),
        [
            "create schema [\"s\"] Some(\"c\")",
            "create schema [\"taken\"] None",
            "create schema [\"taken\"] None",
            "drop schema [\"s\"] cascade=true",
            "drop schema [\"gone\"] cascade=false",
            "drop schema [\"gone\"] cascade=false",
        ]
    );
}

#[test]
fn alter_schema_reaches_the_write_half_as_property_changes() {
    let w = Arc::new(Writer::default());
    let s = with(Some(&w));
    run(&s, "ALTER SCHEMA lake.s SET PROPERTIES ('k'='v')").unwrap();
    run(&s, "ALTER SCHEMA lake.s SET LOCATION 'file:///w/s'").unwrap();
    run(&s, "COMMENT ON SCHEMA lake.s IS 'c'").unwrap();
    run(&s, "COMMENT ON SCHEMA lake.s IS NULL").unwrap();
    let e = run(&s, "ALTER SCHEMA lake.gone SET PROPERTIES ('k'='v')").unwrap_err();
    assert_eq!(e.error_class().name(), "SCHEMA_NOT_FOUND");
    let set = |ns: &str, key: &str, value: &str| {
        format!("alter schema [\"{ns}\"] SetProperty {{ key: \"{key}\", value: \"{value}\" }}")
    };
    assert_eq!(
        w.take(),
        [
            set("s", "k", "v"),
            set("s", "location", "file:///w/s"),
            set("s", "comment", "c"),
            set("s", "comment", ""),
            set("gone", "k", "v"),
        ]
    );
}

#[test]
fn table_ddl_reaches_the_write_half() {
    let w = Arc::new(Writer::default());
    let s = with(Some(&w));
    run(
        &s,
        "CREATE TABLE lake.db.a (x INT NOT NULL) USING parquet LOCATION 'file:///t/a'",
    )
    .unwrap();
    run(&s, "CREATE TABLE IF NOT EXISTS lake.db.b (x INT)").unwrap();
    run(&s, "DROP TABLE lake.db.a").unwrap();
    run(&s, "DROP TABLE IF EXISTS lake.db.gone").unwrap();
    let e = run(&s, "DROP TABLE lake.db.gone").unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(
        w.take(),
        [
            "create table a Some(\"parquet\") ErrorIfExists",
            "create table b Some(\"parquet\") IgnoreIfExists",
            "drop table a purge=false",
            "drop table gone purge=false",
            "drop table gone purge=false",
        ]
    );
}

#[test]
fn a_file_source_reaches_the_catalog_nullable_at_every_level() {
    let w = Arc::new(Writer::default());
    let s = with(Some(&w));
    run(
        &s,
        "CREATE TABLE lake.db.a (x INT NOT NULL, s STRUCT<y: INT NOT NULL>) USING parquet LOCATION 'file:///t/a'",
    )
    .unwrap();
    let columns = w.columns();
    assert_eq!(columns.len(), 2, "{columns:?}");
    for c in &columns {
        assert!(c.contains("nullable=true"), "{c}");
        assert!(!c.contains("nullable: false"), "{c}");
    }
}

#[test]
fn the_default_provider_is_checked_for_delta_too() {
    let w = Arc::new(Writer::default());
    let s = with(Some(&w));
    run(&s, "SET spark.sql.sources.default=delta").unwrap();
    let e = run(&s, "CREATE TABLE lake.db.a (x INT) LOCATION 'file:///t/a'").unwrap_err();
    assert!(e.to_string().contains("delta"), "{e}");
    assert!(
        w.take().is_empty(),
        "the refused CREATE reached the catalog"
    );
}

#[test]
fn clauses_a_catalog_table_cannot_hold_are_refused_before_the_call() {
    let w = Arc::new(Writer::default());
    let s = with(Some(&w));
    for sql in [
        "CREATE OR REPLACE TABLE lake.db.a (x INT) USING delta",
        "CREATE TABLE lake.db.a USING delta AS SELECT 1 AS x",
        "CREATE TABLE lake.db.a (x INT) USING parquet CLUSTERED BY (x) INTO 2 BUCKETS",
        "CREATE TABLE lake.db.a (x INT) USING delta CLUSTER BY (x)",
        "CREATE TABLE lake.db.a (x INT) SKEWED BY (x) ON (1)",
        "CREATE TABLE lake.db.a (x INT) STORED AS PARQUET",
        "CREATE TABLE lake.db.a (x INT) USING parquet OPTIONS (k 'v')",
        "CREATE TABLE lake.db.a (x INT) PARTITIONED BY (p INT)",
        "CREATE TABLE lake.db.a (x INT COMMENT 'c') USING delta",
        "CREATE TABLE lake.db.a (x INT) USING delta LOCATION 'file:///t/a'",
        "CREATE TABLE lake.db.a (x INT) USING DELTA",
        "CREATE SCHEMA lake.s DEFAULT COLLATION UNICODE",
    ] {
        assert!(run(&s, sql).is_err(), "{sql}");
        assert!(w.take().is_empty(), "{sql} reached the catalog");
    }
}

/// The catalog matches a partition column's name exactly, so it gets the column's own spelling.
#[test]
fn a_partition_column_is_named_as_the_column_is() {
    let w = Arc::new(Writer::default());
    let s = with(Some(&w));
    run(
        &s,
        "CREATE TABLE lake.db.p (x INT, Day INT) USING parquet PARTITIONED BY (day)",
    )
    .unwrap();
    assert!(w.take().contains(&"partitioned by [\"Day\"]".to_owned()));
}

#[test]
fn a_catalog_without_a_write_half_refuses_by_name() {
    let s = session(&Arc::new(Lake::default()));
    for (sql, operation) in [
        ("CREATE SCHEMA lake.s", "CREATE SCHEMA"),
        (
            "ALTER SCHEMA lake.s SET PROPERTIES ('k'='v')",
            "ALTER SCHEMA",
        ),
        ("DROP SCHEMA lake.s", "DROP SCHEMA"),
        ("CREATE TABLE lake.db.a (x INT) USING delta", "CREATE TABLE"),
        ("DROP TABLE lake.db.t", "DROP TABLE"),
        (
            "ALTER TABLE lake.db.t RENAME TO db.v",
            "ALTER TABLE .. RENAME TO",
        ),
    ] {
        let e = run(&s, sql).unwrap_err();
        let expected = KrishivError::from(KrishivUnsupportedFeature {
            feature: format!("{operation} in the catalog `lake` (it has no `option.write`)"),
        });
        assert_eq!(
            e.error_class().name(),
            expected.error_class().name(),
            "{sql}"
        );
        assert_eq!(e.to_string(), expected.to_string(), "{sql}");
    }
}

#[test]
fn a_catalog_that_does_not_build_raises_the_build_failure() {
    let s = with(None);
    for sql in [
        "CREATE SCHEMA lake.s",
        "ALTER SCHEMA lake.s SET PROPERTIES ('k'='v')",
        "DROP SCHEMA lake.s",
        "CREATE TABLE lake.db.a (x INT) USING parquet",
        "DROP TABLE lake.db.a",
    ] {
        let e = run(&s, sql).unwrap_err();
        let expected = crate::session::internal("the secret does not resolve".to_owned());
        assert_eq!(
            e.error_class().name(),
            expected.error_class().name(),
            "{sql}"
        );
        assert_eq!(e.to_string(), expected.to_string(), "{sql}");
    }
}

#[test]
fn alter_is_refused_by_the_declared_catalog() {
    let w = Arc::new(Writer::default());
    let s = with(Some(&w));
    let catalog = s.declared_catalogs().catalog("lake").unwrap();
    assert!(catalog.capabilities().writes && catalog.capabilities().namespaces);
    let write = catalog.as_write().unwrap();
    let id = TableIdent {
        catalog: "lake".to_owned(),
        namespace: vec!["db".to_owned()],
        name: "a".to_owned(),
    };
    let ns = ["fixed".to_owned()];
    let errors = [
        block_on(write.alter_namespace(&ns, &[])).unwrap_err(),
        block_on(write.alter_table(&id, krishiv_plan::TableVersion(1), &[])).unwrap_err(),
    ];
    let operations = ["ALTER SCHEMA", "ALTER TABLE"];
    for (e, operation) in errors.into_iter().zip(operations) {
        let expected = KrishivError::from(UnsupportedFeatureCatalogOperation {
            catalog_name: "`lake`".to_owned(),
            operation: operation.to_owned(),
        });
        assert_eq!(e.error_class().name(), expected.error_class().name());
        assert_eq!(e.to_string(), expected.to_string());
    }
    assert!(w.take().is_empty());
}

/// The new name reaches the catalog as written, less a leading catalog name; the catalog decides
/// what a name without a schema means.
#[test]
fn a_rename_reaches_the_write_half_with_the_new_namespace() {
    let w = Arc::new(Writer::default());
    let s = with(Some(&w));
    for (to, namespace) in [
        ("db2.b", "[\"db2\"]"),
        ("lake.db2.b", "[\"db2\"]"),
        ("b", "[]"),
    ] {
        *w.tables() = vec!["db.a".to_owned()];
        run(&s, &format!("ALTER TABLE lake.db.a RENAME TO {to}")).unwrap();
        assert_eq!(
            w.take(),
            [format!("rename [\"db\"] a to {namespace} b")],
            "{to}"
        );
    }
}

/// A rename needs `DROP` on the table and `CREATE` where the new name goes, and takes the
/// table's grants with it.
#[test]
fn a_rename_needs_create_on_the_new_namespace_and_moves_the_grants() {
    let w = Arc::new(Writer::default());
    *w.tables() = vec!["db.a".to_owned()];
    let rt = runtime(Some(&w));
    let store = Arc::new(crate::grants::MemoryGrantStore::new());
    let grants = Arc::new(crate::grants::Grants::new(store));
    let root = grants_session(&rt, &grants, "root", true);
    let ana = grants_session(&rt, &grants, "ana", false);
    let rename = "ALTER TABLE lake.db.a RENAME TO ops.b";
    for grant in [
        "GRANT USAGE ON CATALOG lake TO user:ana",
        "GRANT CREATE ON NAMESPACE lake.db TO user:ana",
        "GRANT DROP ON TABLE lake.db.a TO user:ana",
    ] {
        run(&root, grant).unwrap();
    }
    assert_eq!(
        error_class(&ana, rename),
        "KRISHIV_INSUFFICIENT_PERMISSIONS"
    );
    assert!(
        w.take().is_empty(),
        "the refused rename reached the catalog"
    );
    run(&root, "GRANT CREATE ON NAMESPACE lake.ops TO user:ana").unwrap();
    run(&ana, rename).unwrap();
    assert_eq!(w.take(), ["rename [\"db\"] a to [\"ops\"] b"]);
    let keys = strings(&root, "SHOW GRANTS TO user:ana", 3);
    assert!(keys.iter().any(|k| k.ends_with("ops.b")), "{keys:?}");
    assert!(!keys.iter().any(|k| k.ends_with("db.a")), "{keys:?}");
}
