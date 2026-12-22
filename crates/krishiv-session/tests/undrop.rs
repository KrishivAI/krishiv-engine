// SPDX-License-Identifier: Apache-2.0
//! `UNDROP` and `SHOW .. DROPPED` on a catalog without soft delete answer
//! `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED` naming the catalog, not a parse error.
#![cfg(test)]

use std::sync::Arc;
use std::sync::Mutex;

use arrow_array::cast::AsArray;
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
        // `main` is no catalog here, so `main.s.t` is table `t` of schema `main.s` of the current one.
        (
            "UNDROP TABLE main.s.t WITH ID 'x'",
            "spark_catalog",
            "UNDROP TABLE",
        ),
        ("UNDROP TABLE WITH ID 'x'", "spark_catalog", "UNDROP TABLE"),
        ("UNDROP SCHEMA main.s", "spark_catalog", "UNDROP SCHEMA"),
        ("UNDROP CATALOG main", "spark_catalog", "UNDROP CATALOG"),
        (
            "SHOW TABLES DROPPED IN main.s",
            "spark_catalog",
            "SHOW TABLES DROPPED",
        ),
        (
            "SHOW TABLES DROPPED FROM s LIMIT 3",
            "spark_catalog",
            "SHOW TABLES DROPPED",
        ),
        (
            "SHOW SCHEMAS DROPPED",
            "spark_catalog",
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
    // A timestamp, not text: 2026-12-11 12:00:00 UTC.
    let at = b
        .column_by_name("dropped_at")
        .unwrap()
        .as_primitive::<arrow_array::types::TimestampMicrosecondType>();
    assert_eq!(at.value(0), 1_796_990_400_000_000);
    assert_eq!(column("dropped_by"), "ada");

    // A drop nobody is recorded for lists with a NULL `dropped_by`.
    bin.dropped.lock().unwrap().push(DroppedObject {
        id: "d2".to_owned(),
        kind: DroppedKind::Table,
        name: vec!["s".to_owned(), "u".to_owned()],
        dropped_at_micros: 0,
        dropped_by: None,
    });
    let df = block_on(s.sql("SHOW TABLES DROPPED IN bin.s")).unwrap();
    let batches = block_on(df.collect()).unwrap();
    let by = batches[0].column_by_name("dropped_by").unwrap();
    assert_eq!(by.null_count(), 1);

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

fn kept(bin: &Bin, kind: DroppedKind, name: &[&str], id: Option<&str>) -> bool {
    bin.undropped.lock().unwrap().contains(&(
        kind,
        name.iter().map(|p| (*p).to_owned()).collect(),
        id.map(str::to_owned),
    ))
}

/// The statement is routed by the rule the access check uses: a first part that is a registered
/// catalog qualifies the name, whatever its length (review F1).
#[test]
fn routing_follows_the_catalog_resolution_of_the_access_check() {
    let bin = Arc::new(Bin::default());
    let s = session_over(Arc::clone(&bin));
    // Current catalog `spark_catalog`, `bin` registered.
    block_on(s.sql("UNDROP TABLE bin.t")).unwrap();
    assert!(kept(&bin, DroppedKind::Table, &["t"], None));
    block_on(s.sql("UNDROP TABLE bin.a.b.t")).unwrap();
    assert!(kept(&bin, DroppedKind::Table, &["a", "b", "t"], None));
    block_on(s.sql("UNDROP SCHEMA bin.a.b")).unwrap();
    assert!(kept(&bin, DroppedKind::Schema, &["a", "b"], None));
    block_on(s.sql("UNDROP SCHEMA bin.a")).unwrap();
    assert!(kept(&bin, DroppedKind::Schema, &["a"], None));
    // `c` is no catalog: `c.s.t` names a table of schema `c.s` of the current catalog.
    let e = refusal(&s, "UNDROP TABLE c.s.t");
    assert!(e.to_string().contains("spark_catalog"), "{e}");
    // A dropped catalog is answered by the current one.
    let e = refusal(&s, "UNDROP CATALOG bin");
    assert!(e.to_string().contains("spark_catalog"), "{e}");
    // `IN` of schemas names a catalog.
    let e = refusal(&s, "SHOW SCHEMAS DROPPED IN nocat");
    assert_eq!(e.error_class(), ErrorClass::CatalogNotFound, "{e}");
    // A namespace is not a catalog: it was authorized as one and lists nothing of another's.
    let e = refusal(&s, "SHOW SCHEMAS DROPPED IN other.bin");
    assert_eq!(e.error_class(), ErrorClass::CatalogNotFound, "{e}");
    // Unqualified names, and `WITH ID` alone, follow the current catalog.
    // `USE bin` alone leaves no namespace, as Spark's `defaultNamespace()` of a catalog plugin
    // (W1 step 2): name `default` to make it current.
    block_on(s.sql("USE bin.default")).unwrap();
    bin.dropped.lock().unwrap().push(DroppedObject {
        id: "d9".to_owned(),
        kind: DroppedKind::Table,
        name: vec!["default".to_owned(), "t".to_owned()],
        dropped_at_micros: 0,
        dropped_by: None,
    });
    block_on(s.sql("UNDROP TABLE t")).unwrap();
    assert!(kept(&bin, DroppedKind::Table, &["t"], None));
    // An id the current namespace does not list is refused: the catalog would restore it into
    // the namespace it was dropped from, which the statement was not authorized for.
    let e = refusal(&s, "UNDROP TABLE WITH ID 'nope'");
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
    // So is a listed id when a bare `USE bin` left no current namespace: entered from another
    // catalog, as `USE` of the current one keeps its namespace (Spark's `setCurrentCatalog`).
    block_on(s.sql("USE spark_catalog.default")).unwrap();
    block_on(s.sql("USE bin")).unwrap();
    let e = refusal(&s, "UNDROP TABLE WITH ID 'd9'");
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
    block_on(s.sql("USE bin.default")).unwrap();
    block_on(s.sql("UNDROP TABLE WITH ID 'd9'")).unwrap();
    assert!(kept(&bin, DroppedKind::Table, &[], Some("d9")));
    block_on(s.sql("UNDROP CATALOG x")).unwrap();
    assert!(kept(&bin, DroppedKind::Catalog, &["x"], None));
}

/// A policy that answers `Allow` except for the listed privileges.
#[derive(Debug)]
struct Denying(Vec<krishiv_plan::analyzer::Privilege>);

impl krishiv_plan::analyzer::AccessPolicy for Denying {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(0)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_plan::analyzer::Principal,
        _: &'a krishiv_plan::analyzer::Securable,
        privilege: krishiv_plan::analyzer::Privilege,
    ) -> BoxFuture<'a, Result<krishiv_plan::analyzer::AccessDecision, KrishivError>> {
        let decision = if self.0.contains(&privilege) {
            krishiv_plan::analyzer::AccessDecision::Deny {
                reason: "no".to_owned(),
            }
        } else {
            krishiv_plan::analyzer::AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

fn session_denying(bin: Arc<Bin>, deny: Vec<krishiv_plan::analyzer::Privilege>) -> Session {
    use krishiv_plan::analyzer::{Principal, PrincipalKind};
    let rt = EngineRuntime::builder()
        .catalogs(
            CatalogSetup::new(DeclMode::Embedded)
                .factory(Arc::new(BinFactory(bin)))
                .setting("krishiv.catalog.bin.type", "memory"),
        )
        .build()
        .unwrap();
    Session::builder()
        .runtime(rt)
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(Denying(deny)))
        .build()
        .unwrap()
}

#[test]
fn undrop_needs_create_and_the_listing_needs_browse() {
    use krishiv_plan::analyzer::Privilege;
    let bin = Arc::new(Bin::default());
    let s = session_denying(Arc::clone(&bin), vec![Privilege::Create]);
    for sql in [
        "UNDROP TABLE bin.s.t",
        "UNDROP TABLE t",
        "UNDROP TABLE WITH ID 'x'",
        "UNDROP SCHEMA bin.s",
    ] {
        let e = refusal(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInsufficientPermissions,
            "{sql}: {e}"
        );
    }
    assert!(bin.undropped.lock().unwrap().is_empty());

    let s = session_denying(Arc::clone(&bin), vec![Privilege::Browse, Privilege::Select]);
    for sql in [
        "SHOW TABLES DROPPED IN bin.s",
        "SHOW TABLES DROPPED",
        "SHOW SCHEMAS DROPPED IN bin",
        "SHOW CATALOGS DROPPED",
    ] {
        let e = refusal(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInsufficientPermissions,
            "{sql}: {e}"
        );
    }

    // A catalog is an administrator's act.
    let s = session_denying(Arc::clone(&bin), vec![Privilege::Manage]);
    let e = refusal(&s, "UNDROP CATALOG x");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInsufficientPermissions,
        "{e}"
    );
    assert!(bin.undropped.lock().unwrap().is_empty());
}

/// An undrop reaches the catalog once, with the resolved name. (The epoch a cached plan is keyed
/// on is the catalog's duty, ADR draft §4; the fixture moves it itself, so it is not asserted.)
#[test]
fn an_undrop_reaches_the_catalog_once() {
    let bin = Arc::new(Bin::default());
    let s = session_over(Arc::clone(&bin));
    block_on(s.sql("UNDROP TABLE bin.s.t")).unwrap();
    assert_eq!(
        *bin.undropped.lock().unwrap(),
        [(
            DroppedKind::Table,
            vec!["s".to_owned(), "t".to_owned()],
            None
        )]
    );
}

/// Allows everything and records each `Create` check's securable.
struct Recording(Mutex<Vec<String>>);

impl krishiv_plan::analyzer::AccessPolicy for Recording {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(0)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_plan::analyzer::Principal,
        securable: &'a krishiv_plan::analyzer::Securable,
        privilege: krishiv_plan::analyzer::Privilege,
    ) -> BoxFuture<'a, Result<krishiv_plan::analyzer::AccessDecision, KrishivError>> {
        if privilege == krishiv_plan::analyzer::Privilege::Create {
            self.0.lock().unwrap().push(format!("{securable:?}"));
        }
        Box::pin(std::future::ready(Ok(
            krishiv_plan::analyzer::AccessDecision::Allow,
        )))
    }
}

fn dropped(kind: DroppedKind, name: &[&str], id: &str) -> DroppedObject {
    DroppedObject {
        id: id.to_owned(),
        kind,
        name: name.iter().map(|p| (*p).to_owned()).collect(),
        dropped_at_micros: 0,
        dropped_by: None,
    }
}

/// `UNDROP SCHEMA WITH ID` may restore any schema of the current catalog, so it asks `CREATE` on
/// the catalog, not on the current schema; a table by id asks it on the current namespace and
/// restores only a table of exactly that namespace, not one of a schema below it.
#[test]
fn an_undrop_by_id_alone_is_checked_where_the_id_may_restore() {
    let bin = Arc::new(Bin::default());
    {
        let mut all = bin.dropped.lock().unwrap();
        all.push(dropped(DroppedKind::Table, &["default", "t"], "direct"));
        all.push(dropped(
            DroppedKind::Table,
            &["default", "sub", "t"],
            "nested",
        ));
        all.push(dropped(DroppedKind::Schema, &["x"], "sch"));
        all.push(dropped(DroppedKind::Schema, &["x", "y"], "nested_sch"));
    }
    let policy = Arc::new(Recording(Mutex::new(Vec::new())));
    let rt = EngineRuntime::builder()
        .catalogs(
            CatalogSetup::new(DeclMode::Embedded)
                .factory(Arc::new(BinFactory(Arc::clone(&bin))))
                .setting("krishiv.catalog.bin.type", "memory"),
        )
        .build()
        .unwrap();
    let s = Session::builder()
        .runtime(rt)
        .access_policy(Arc::clone(&policy) as _)
        .build()
        .unwrap();
    // `USE bin` alone leaves no namespace, as Spark's `defaultNamespace()` of a catalog plugin
    // (W1 step 2): name `default` to make it current.
    block_on(s.sql("USE bin.default")).unwrap();

    policy.0.lock().unwrap().clear();
    block_on(s.sql("UNDROP SCHEMA WITH ID 'sch'")).unwrap();
    let checked = policy.0.lock().unwrap().clone();
    assert_eq!(checked, vec!["Namespace([\"bin\"])".to_owned()]);
    assert!(kept(&bin, DroppedKind::Schema, &[], Some("sch")));
    // A nested schema is not the catalog's own: `UNDROP SCHEMA x.y` asks `CREATE` on `x`, which an
    // id alone (authorized on the catalog) does not carry.
    let e = refusal(&s, "UNDROP SCHEMA WITH ID 'nested_sch'");
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
    assert!(!kept(&bin, DroppedKind::Schema, &[], Some("nested_sch")));

    let e = refusal(&s, "UNDROP TABLE WITH ID 'nested'");
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
    policy.0.lock().unwrap().clear();
    block_on(s.sql("UNDROP TABLE WITH ID 'direct'")).unwrap();
    assert_eq!(
        *policy.0.lock().unwrap(),
        vec!["Namespace([\"bin\", \"default\"])".to_owned()]
    );
    assert!(kept(&bin, DroppedKind::Table, &[], Some("direct")));
    assert!(!kept(&bin, DroppedKind::Table, &[], Some("nested")));

    // The named form is held to the same listing: an id of another table is refused.
    let e = refusal(&s, "UNDROP TABLE bin.default.u WITH ID 'direct'");
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
}

/// `global_temp` and `system` resolve in the access check to the session catalog's registry and
/// the system catalog, not to the current catalog: the statements refuse them rather than list or
/// restore from another place than the one that was authorized.
#[test]
fn global_temp_and_system_are_refused_not_resolved_to_the_current_catalog() {
    let bin = Arc::new(Bin::default());
    let s = session_over(Arc::clone(&bin));
    // `USE bin` alone leaves no namespace, as Spark's `defaultNamespace()` of a catalog plugin
    // (W1 step 2): name `default` to make it current.
    block_on(s.sql("USE bin.default")).unwrap();
    for (sql, catalog) in [
        ("SHOW TABLES DROPPED IN global_temp", "spark_catalog"),
        ("UNDROP TABLE global_temp.v", "spark_catalog"),
        ("UNDROP SCHEMA global_temp", "spark_catalog"),
        ("SHOW TABLES DROPPED IN system", "system"),
    ] {
        let e = refusal(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogSoftDeleteUnsupported,
            "{sql}: {e}"
        );
        assert!(e.to_string().contains(catalog), "{sql}: {e}");
    }
    // The refusal names its own statement.
    let e = refusal(&s, "SHOW TABLES DROPPED IN global_temp");
    assert!(e.to_string().contains("SHOW TABLES DROPPED"), "{e}");
    assert!(bin.undropped.lock().unwrap().is_empty());

    // `system` is the system catalog only for the listing's check: `UNDROP`'s checks read it as a
    // plain table or schema name of the current catalog.
    block_on(s.sql("UNDROP TABLE system")).unwrap();
    assert!(kept(&bin, DroppedKind::Table, &["default", "system"], None));
    block_on(s.sql("UNDROP SCHEMA system")).unwrap();
    assert!(kept(&bin, DroppedKind::Schema, &["system"], None));
}
