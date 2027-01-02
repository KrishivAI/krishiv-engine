// SPDX-License-Identifier: Apache-2.0
//! `read-restrictions` of an Iceberg REST catalog applied to SQL: a fake catalog sends a row filter and column masks
//! with `loadTable`, and no statement shows, counts or writes more than they allow. `iceberg_rest/restrictions_tests.rs`
//! has the parsing, `krishiv_kernels::iceberg_mask` the masks value by value.

use std::os::unix::fs::PermissionsExt as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_plan::analyzer::PolicyVersion;
use krishiv_session::auth::{
    CredentialKind, ExchangeClaims, InboundCredential, Method, Role, RolePolicy,
};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{CallerCatalog, CatalogDeps, CatalogFactory, CatalogSetup};
use krishiv_session::functions::expr;
use krishiv_session::{EngineRuntime, PushStart, PushTarget, Session};
use serde_json::{Value, json};

use super::IcebergRestFactory;
use super::read_tests::{pairs, rows, session, session_with};
use super::tests::path;
use super::write_tests::{Fault, catalog, fork};
use crate::iceberg_rest::ACT_AS_USER;
use crate::iceberg_rest::test_server::{Reply, Server, serve};

const TABLE: &str = "/v1/namespaces/db/tables/t";
const READ: &str = "SELECT id, name FROM lake.db.t";

/// Rows with `id <= n` only.
fn up_to(n: i64) -> Value {
    json!({"type": "lt-eq", "left": {"type": "reference", "id": 1}, "right": n})
}

/// `action` on column `name`.
fn masked(action: &str) -> Value {
    json!([{"field-id": 2, "action": action}])
}

fn load(table: &WrittenTable, restrictions: &Value) -> Reply {
    let body = json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {},
        "read-restrictions": restrictions,
    });
    Reply::Json(200, body.to_string())
}

/// A catalog whose `db.t` has `restrictions(user)`, the user as the request names it (`""` for none).
fn restricted(
    table: WrittenTable,
    restrictions: impl Fn(&str) -> Value + Send + Sync + 'static,
) -> Server {
    serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        "/v1/namespaces" => Reply::Json(200, r#"{"namespaces": [["db"]]}"#.into()),
        TABLE => load(&table, &restrictions(r.header(ACT_AS_USER).unwrap_or(""))),
        _ => Reply::Json(
            404,
            r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#.into(),
        ),
    })
}

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// Every text value of the first column of `sql`.
#[expect(clippy::unwrap_used, reason = "test helper")]
fn first_column(s: &Session, sql: &str) -> String {
    let mut out = String::new();
    for b in run(s, sql).unwrap() {
        let c = b.column(0);
        for i in 0..b.num_rows() {
            if let Some(v) = c.as_string_view_opt() {
                out.push_str(v.value(i));
            } else {
                out.push_str(c.as_string::<i32>().value(i));
            }
            out.push('\n');
        }
    }
    out
}

/// `sql` fails with `KRISHIV_CATALOG_TABLE_UNSUPPORTED`, and the error says nothing of the restriction.
#[expect(clippy::expect_used, reason = "test helper")]
fn refused(s: &Session, sql: &str) {
    let e = run(s, sql).map(|_| ()).expect_err(sql);
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{sql}: {e}"
    );
    silent(sql, &e.to_string());
}

fn silent(sql: &str, text: &str) {
    for hidden in ["mask-", "sha-256", "lt-eq", "__iceberg"] {
        assert!(!text.contains(hidden), "{sql}: {hidden}: {text}");
    }
}

/// `file` as a token file only its owner reads.
fn write_token(file: &std::path::Path) -> std::io::Result<()> {
    std::fs::write(file, "good-1\n")?;
    std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600))
}

/// A session whose catalog calls name the session's user, and the sessions of its users.
fn acting(server: &Server, token: &std::path::Path) -> impl Fn(&str) -> Session + use<> {
    let token = format!("file:{}", token.display());
    let base = session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.allowInsecure", "true"),
            ("krishiv.catalog.lake.auth", "token"),
            ("krishiv.catalog.lake.token", token.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.actAsUser", "true"),
        ],
        &[("krishiv.resultCache.enabled", "true")],
    );
    move |name| {
        base.new_session_as(
            Principal::new(name, PrincipalKind::User),
            Arc::new(RolePolicy::new(
                Some(Role::Admin),
                Role::Admin,
                PolicyVersion(1),
            )),
        )
    }
}

/// The filter sees the stored values and the reader the masked ones, whatever the statement asks.
#[test]
fn a_read_shows_only_what_the_restrictions_allow() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let first = table.snapshots[0];
    let server = restricted(table, |_| {
        json!({
            // On the masked column: the filter must see `b`, which the reader does not.
            "required-row-filter": {"type": "or", "left": up_to(1), "right":
                {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "c"}},
            "required-column-projections": masked("mask-to-fixed-value"),
        })
    });
    let s = session(&server, None);
    let hidden = "XXXXXXXX";
    assert_eq!(rows(&s, READ), pairs(&[(1, hidden), (3, hidden)]));
    // The reader's own filter runs on the masked value.
    assert_eq!(rows(&s, &format!("{READ} WHERE name = 'c'")), []);
    assert_eq!(
        rows(&s, &format!("{READ} WHERE name = '{hidden}' AND id > 1")),
        pairs(&[(3, hidden)])
    );
    // Whole-table answers are of the rows and values shown, not of the files' metadata.
    assert_eq!(
        rows(&s, "SELECT count(*), 'n' FROM lake.db.t"),
        pairs(&[(2, "n")])
    );
    assert_eq!(
        rows(&s, "SELECT max(id), min(name) FROM lake.db.t"),
        pairs(&[(3, hidden)])
    );
    assert_eq!(
        rows(&s, "SELECT count(*), 'n' FROM lake.db.t WHERE id = 2"),
        pairs(&[(0, "n")])
    );
    // An older version has the same restrictions.
    assert_eq!(
        rows(
            &s,
            &format!("SELECT id, name FROM lake.db.t VERSION AS OF {first}")
        ),
        pairs(&[(1, hidden)])
    );
    // Both sides of a self-join, and a subquery.
    assert_eq!(
        rows(
            &s,
            "SELECT a.id, b.name FROM lake.db.t a JOIN lake.db.t b ON a.id = b.id"
        ),
        pairs(&[(1, hidden), (3, hidden)])
    );
    assert_eq!(
        rows(
            &s,
            "SELECT id, 'x' FROM VALUES (1L), (2L), (3L) AS v(id) WHERE id IN (SELECT id FROM lake.db.t)"
        ),
        pairs(&[(1, "x"), (3, "x")])
    );
}

#[test]
fn explain_does_not_show_the_restrictions() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = restricted(table, |_| {
        json!({
            "required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 1}, "right": 918_273},
            "required-column-projections": masked("sha-256-query-local"),
        })
    });
    let s = session(&server, None);
    for mode in ["", "EXTENDED", "FORMATTED", "COST", "CODEGEN"] {
        let sql = format!("EXPLAIN {mode} {READ} WHERE id > 1");
        let text = first_column(&s, &sql);
        // There is no generated code, so `CODEGEN` shows no plan.
        assert!(
            mode == "CODEGEN" || text.contains("SecurityBarrier"),
            "{sql}: {text}"
        );
        assert!(!text.contains("918273"), "{sql}: {text}");
        silent(&sql, &text);
        // Nor what the files hold, which counts the rows the reader must not see.
        assert!(!text.contains("rowCount"), "{sql}: {text}");
    }
}

/// `sha-256-query-local`: equal values match within a query and differ between queries, cached or not.
#[test]
fn a_query_local_digest_holds_for_one_query() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = restricted(
        table,
        |_| json!({"required-column-projections": masked("sha-256-query-local")}),
    );
    let s = session(&server, None);
    s.conf().set("krishiv.resultCache.enabled", "true").unwrap();
    // Both sides of a join digest with the same salt.
    assert_eq!(
        rows(
            &s,
            "SELECT a.id, 'x' FROM lake.db.t a JOIN lake.db.t b ON a.name = b.name"
        ),
        pairs(&[(1, "x"), (2, "x"), (3, "x")])
    );
    let once = rows(&s, READ);
    assert_eq!(once.len(), 3);
    assert_ne!(once[0].1, once[1].1);
    let again = rows(&s, READ);
    assert_ne!(once, again, "the result cache kept a salted answer");
    // `CACHE TABLE` keeps nothing of it either.
    run(&s, "CACHE TABLE lake.db.t").unwrap();
    assert_ne!(rows(&s, READ), rows(&s, READ));
    // One prepared frame, collected twice, is two queries.
    let df = block_on(s.sql(READ)).unwrap();
    let (a, b) = (
        block_on(df.collect()).unwrap(),
        block_on(df.collect()).unwrap(),
    );
    assert_ne!(a, b);
}

/// Two users of one server, one restricted and one not: no cache answers one with the other's rows.
#[test]
fn each_user_reads_by_their_own_restrictions() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let token = dir.path().join("token");
    write_token(&token).unwrap();
    let server = restricted(table, |user| match user {
        "ana" => json!(null),
        "bob" => json!({
            "required-row-filter": up_to(2),
            "required-column-projections": masked("mask-alphanum"),
        }),
        _ => json!({"required-row-filter": false}),
    });
    let as_user = acting(&server, &token);
    let (ana, bob, eve) = (as_user("ana"), as_user("bob"), as_user("eve"));
    let all = pairs(&[(1, "a"), (2, "b"), (3, "c")]);
    let some = pairs(&[(1, "x"), (2, "x")]);
    // Twice each, in both orders: the second reads may come from a cache.
    for _ in 0..2 {
        assert_eq!(rows(&ana, READ), all);
        assert_eq!(rows(&bob, READ), some);
        assert_eq!(rows(&eve, READ), []);
    }
    run(&ana, "CACHE TABLE lake.db.t").unwrap();
    assert_eq!(rows(&bob, READ), some);
    assert_eq!(rows(&eve, READ), []);
    run(&bob, "CACHE TABLE lake.db.t").unwrap();
    assert_eq!(rows(&ana, READ), all);
    assert_eq!(rows(&bob, READ), some);
    assert_eq!(
        rows(&bob, "SELECT count(*), min(name) FROM lake.db.t"),
        pairs(&[(2, "x")])
    );
    assert_eq!(
        rows(&ana, "SELECT count(*), min(name) FROM lake.db.t"),
        pairs(&[(3, "a")])
    );
}

/// The catalog is always asked for the reader, who has no token of the definer's to use: a definer view over a table
/// the catalog restricts for its reader is refused, and never read around the restriction.
#[test]
fn a_definer_view_over_a_table_restricted_for_its_reader_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let token = dir.path().join("token");
    write_token(&token).unwrap();
    let server = restricted(table, |user| match user {
        "ana" => json!({"required-row-filter": up_to(2)}),
        "bob" => json!({"required-column-projections": masked("mask-alphanum")}),
        _ => json!(null),
    });
    let as_user = acting(&server, &token);
    let (ana, bob) = (as_user("ana"), as_user("bob"));
    for (name, security) in [("dv", "SQL SECURITY DEFINER"), ("iv", "")] {
        run(
            &ana,
            &format!("CREATE VIEW spark_catalog.default.{name} {security} AS {READ}"),
        )
        .unwrap();
    }
    for reader in [&ana, &bob] {
        for sql in [
            "SELECT id, name FROM spark_catalog.default.dv",
            "SELECT count(*) FROM spark_catalog.default.dv",
        ] {
            let e = run(reader, sql).map(|_| ()).expect_err(sql);
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivInsufficientPermissions,
                "{sql}: {e}"
            );
            silent(sql, &e.to_string());
        }
    }
    // A reader the catalog does not restrict reads what the catalog lets that reader read.
    assert_eq!(
        rows(
            &as_user("cat"),
            "SELECT id, name FROM spark_catalog.default.dv"
        ),
        pairs(&[(1, "a"), (2, "b"), (3, "c")])
    );
    assert_eq!(
        rows(&bob, "SELECT id, name FROM spark_catalog.default.iv"),
        pairs(&[(1, "x"), (2, "x"), (3, "x")])
    );
}

/// A restricted table takes rows the statement brings; whatever reads, rewrites or lists its rows is refused.
#[test]
fn a_restricted_table_takes_only_appends_of_other_rows() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    lake.lock().unwrap().restrictions = Some(json!({
        "required-row-filter": up_to(2),
        "required-column-projections": masked("mask-alphanum"),
    }));
    let s = session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    );
    let posts = || server.seen().iter().filter(|r| r.method == "POST").count();
    for sql in [
        "UPDATE lake.db.t SET name = 'z' WHERE id = 3",
        "DELETE FROM lake.db.t WHERE id = 3",
        "MERGE INTO lake.db.t USING (SELECT 3L AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE",
        "INSERT OVERWRITE lake.db.t VALUES (9, 'z')",
    ] {
        let e = run(&s, sql).map(|_| ()).expect_err(sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInsufficientPermissions,
            "{sql}: {e}"
        );
        silent(sql, &e.to_string());
    }
    for sql in [
        "CALL lake.system.rewrite_data_files(table => 'db.t')",
        "ALTER TABLE lake.db.t DROP COLUMN name",
    ] {
        refused(&s, sql);
    }
    // Rows read through the barrier go into no table: the copy would have no restrictions.
    let e = run(&s, "INSERT INTO lake.db.t SELECT id, name FROM lake.db.t").unwrap_err();
    silent("INSERT SELECT", &e.to_string());
    // The metadata tables list every file with its bounds.
    for t in ["files", "snapshots", "history", "manifests"] {
        let e = run(&s, &format!("SELECT * FROM lake.db.t.{t}")).unwrap_err();
        silent(t, &e.to_string());
    }
    assert_eq!(posts(), 0);
    run(&s, "INSERT INTO lake.db.t VALUES (0, 'new'), (9, 'new')").unwrap();
    assert_eq!(posts(), 1);
    // The writer sees of its own rows what it may see of the others.
    run(&s, "REFRESH TABLE lake.db.t").unwrap();
    assert_eq!(rows(&s, READ), pairs(&[(0, "xxx"), (1, "x"), (2, "x")]));
}

/// A `MERGE` copies no row of a restricted source into a table without the restrictions.
#[test]
fn a_restricted_table_is_no_source_of_a_merge() {
    let (from, to) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (limited, lake) = catalog(&write_table(from.path()).unwrap(), &[]);
    lake.lock().unwrap().restrictions = Some(json!({
        "required-row-filter": up_to(2),
        "required-column-projections": masked("mask-alphanum"),
    }));
    let (open, _) = catalog(&write_table(to.path()).unwrap(), &[]);
    let s = session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", limited.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.own.type", "iceberg-rest"),
            ("krishiv.catalog.own.uri", open.base.as_str()),
            ("krishiv.catalog.own.storage", "allowed-prefixes"),
            ("krishiv.catalog.own.option.write", "true"),
        ],
        &[],
    );
    let merge = |source: &str| {
        format!(
            "MERGE INTO own.db.t t USING {source} s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT *"
        )
    };
    let all = pairs(&[(1, "a"), (2, "b"), (3, "c")]);
    for source in [
        "lake.db.t",
        "(SELECT id, name FROM lake.db.t WHERE id = 1)",
        "(SELECT max(id) AS id, 'n' AS name FROM lake.db.t)",
    ] {
        let sql = merge(source);
        let e = run(&s, &sql).map(|_| ()).expect_err(&sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInsufficientPermissions,
            "{sql}: {e}"
        );
        silent(&sql, &e.to_string());
        assert_eq!(rows(&s, "SELECT id, name FROM own.db.t"), all);
    }
    // `DataFrame.mergeInto` hands the frame itself over, not its text.
    let e = block_on(async {
        s.sql("SELECT id + 10 AS id, name FROM lake.db.t")
            .await?
            .alias("s")
            .merge_into("own.db.t", expr("t.id = s.id")?)
            .when_not_matched(None)
            .insert_all()
            .merge()
            .await
    })
    .expect_err("mergeInto");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInsufficientPermissions,
        "{e}"
    );
    silent("mergeInto", &e.to_string());
    assert_eq!(rows(&s, "SELECT id, name FROM own.db.t"), all);
    assert!(open.seen().iter().all(|r| r.method != "POST"));
    // The same statement from rows of its own goes through: the source is what was refused.
    run(&s, &merge("(SELECT 4L AS id, 'd' AS name)")).unwrap();
    assert!(open.seen().iter().any(|r| r.method == "POST"));
}

/// A restriction Krishiv does not apply refuses the read, and nothing else is read instead.
#[test]
fn a_restriction_that_is_not_applied_refuses_the_read() {
    for restrictions in [
        json!({"required-column-projections": masked("mask-with-a-new-action")}),
        json!({"required-column-projections": [{"field-id": 99, "action": "mask-alphanum"}]}),
        json!({"required-column-projections": [{"field-id": 1, "action": "mask-alphanum"}]}),
        // `id` takes no NULL.
        json!({"required-column-projections": [{"field-id": 1, "action": "replace-with-null"}]}),
        json!({"required-row-filter": {"type": "st-within", "left": 1, "right": 2}}),
        json!({"required-row-filter": {"type": "lt-eq", "left": {"type": "reference", "id": 1}, "right": "mask-x"}}),
        json!({"a-new-kind": true}),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let table = write_table(dir.path()).unwrap();
        let sent = restrictions.clone();
        let server = restricted(table, move |_| sent.clone());
        let s = session(&server, None);
        for sql in [READ, "SELECT count(*) FROM lake.db.t"] {
            let e = run(&s, sql).map(|_| ()).expect_err(sql);
            silent(&format!("{restrictions}"), &e.to_string());
        }
    }
    // One that restricts nothing is no restriction.
    let dir = tempfile::tempdir().unwrap();
    let server = restricted(
        write_table(dir.path()).unwrap(),
        |_| json!({"required-row-filter": true, "required-column-projections": []}),
    );
    assert_eq!(rows(&session(&server, None), READ).len(), 3);
}

/// The factory with a `loadTable` answer that ends at once.
#[derive(Debug)]
struct NoCache;

impl CatalogFactory for NoCache {
    fn kind(&self) -> CatalogType {
        CatalogType::IcebergRest
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        IcebergRestFactory.validate(decl, deps)
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        IcebergRestFactory::build_with_ttl(decl, deps, std::time::Duration::ZERO)
    }
}

/// A session on `server`'s catalog `lake` that asks it again for every analysis.
fn loading_each_time(server: &Server) -> Result<Session, KrishivError> {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(NoCache))
        .setting("krishiv.catalog.lake.type", "iceberg-rest")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "allowed-prefixes");
    let runtime = EngineRuntime::builder().catalogs(setup).build()?;
    Session::builder().runtime(runtime).build()
}

/// A query over a registered table ends when the catalog restricts the table in every other answer, whichever
/// answer comes first.
#[test]
fn a_query_ends_when_the_restrictions_change_with_each_answer() {
    for first in [0, 1] {
        let dir = tempfile::tempdir().unwrap();
        let table = write_table(dir.path()).unwrap();
        let (on, loads) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicUsize::new(first)),
        );
        let (now, count) = (Arc::clone(&on), Arc::clone(&loads));
        let server = restricted(table, move |_| {
            // The answers settle after 200, so a query that asks without end fails the count below.
            let n = if now.load(Ordering::SeqCst) {
                count.fetch_add(1, Ordering::SeqCst)
            } else {
                1
            };
            if n % 2 == 0 && n < 200 {
                json!({"required-row-filter": up_to(1)})
            } else {
                Value::Null
            }
        });
        let s = loading_each_time(&server).unwrap();
        block_on(s.sql("CACHE LAZY TABLE lake.db.t")).unwrap();
        block_on(async { s.sql("SELECT 1").await.unwrap().collect().await }).unwrap();
        on.store(true, Ordering::SeqCst);
        for _ in 0..3 {
            let seen = rows(&s, READ).len();
            assert!([1, 3].contains(&seen), "{seen} rows");
        }
        let asked = loads.load(Ordering::SeqCst) - first;
        assert!((3..=30).contains(&asked), "{asked} loads");
    }
}

/// A frame the program keeps does not go on reading what its catalog no longer allows.
#[test]
fn a_kept_frame_follows_a_changed_restriction() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let limited = Arc::new(AtomicBool::new(false));
    let now = Arc::clone(&limited);
    let server = restricted(table, move |_| {
        if now.load(Ordering::SeqCst) {
            json!({"required-row-filter": up_to(1)})
        } else {
            Value::Null
        }
    });
    let s = loading_each_time(&server).unwrap();
    let frame = block_on(s.sql(READ)).unwrap();
    let count = || -> usize {
        let batches = block_on(frame.collect()).unwrap();
        batches.iter().map(RecordBatch::num_rows).sum()
    };
    assert_eq!(count(), 3);
    limited.store(true, Ordering::SeqCst);
    assert_eq!(count(), 1);
    limited.store(false, Ordering::SeqCst);
    assert_eq!(count(), 3);
    // Registered without restrictions, and without rows yet when the first restricted read comes.
    block_on(s.sql("CACHE LAZY TABLE lake.db.t")).unwrap();
    block_on(async { s.sql("SELECT 1").await.unwrap().collect().await }).unwrap();
    for (restricted, seen) in [(true, 1), (false, 3), (true, 1)] {
        limited.store(restricted, Ordering::SeqCst);
        assert_eq!(count(), seen, "restricted: {restricted}");
    }
}

/// Two tokens of one user with the same claims, and a catalog that restricts by the token: neither the kept metadata
/// nor a kept frame of one token answers the other.
#[test]
fn each_token_of_a_user_reads_by_its_own_restrictions() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        TABLE if r.header("authorization") == Some("Bearer narrow-jwt") => {
            load(&table, &json!({"required-row-filter": up_to(1)}))
        }
        TABLE => load(&table, &Value::Null),
        _ => Reply::Json(
            404,
            r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#.into(),
        ),
    });
    let s = session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.allowInsecure", "true"),
            ("krishiv.catalog.lake.auth", "delegated"),
            ("krishiv.catalog.lake.delegation", "forward"),
            ("krishiv.catalog.lake.audience", "krishiv"),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ],
        &[("krishiv.resultCache.enabled", "true")],
    )
    .new_session_as(
        Principal::new("ana", PrincipalKind::User),
        Arc::new(RolePolicy::new(
            Some(Role::Admin),
            Role::Admin,
            PolicyVersion(1),
        )),
    );
    let sign_in = |token: &str| {
        s.set_inbound_credential(
            Method::Oidc,
            Some(InboundCredential::new(
                CredentialKind::Oidc,
                krishiv_common::secret::SecretString::new(token),
                ExchangeClaims::with_audiences(vec!["krishiv".to_owned()]),
                std::time::SystemTime::now() + std::time::Duration::from_secs(3600),
            )),
        );
    };
    sign_in("wide-jwt");
    let frame = block_on(s.sql(READ)).unwrap();
    let count = || -> usize {
        let batches = block_on(frame.collect()).unwrap();
        batches.iter().map(RecordBatch::num_rows).sum()
    };
    assert_eq!((count(), rows(&s, READ).len()), (3, 3));
    sign_in("narrow-jwt");
    assert_eq!((count(), rows(&s, READ).len()), (1, 1));
    sign_in("wide-jwt");
    assert_eq!((count(), rows(&s, READ).len()), (3, 3));
    // One load for each token: the answers are kept, apart.
    let loads = server.seen().iter().filter(|r| path(r) == TABLE).count();
    assert_eq!(loads, 2);
    // A kept relation follows the token too.
    block_on(s.sql("CACHE TABLE lake.db.t")).unwrap();
    for (token, seen) in [("wide-jwt", 3), ("narrow-jwt", 1), ("wide-jwt", 3)] {
        sign_in(token);
        assert_eq!((count(), rows(&s, READ).len()), (seen, seen), "{token}");
    }
}

/// A session on `server`'s writable catalog `lake`.
fn writer(server: &Server) -> Session {
    session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    )
}

fn posts(server: &Server) -> usize {
    server.seen().iter().filter(|r| r.method == "POST").count()
}

/// A change that starts from a kept answer without restrictions and loads the table again before its first commit
/// sends nothing once the catalog has them.
#[test]
fn a_table_restricted_after_the_plan_takes_no_change() {
    for sql in [
        "ALTER TABLE lake.db.t DROP COLUMN name",
        "CALL lake.system.rewrite_manifests('db.t')",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let table = write_table(dir.path()).unwrap();
        let (server, lake) = catalog(&table, &[]);
        let s = writer(&server);
        assert_eq!(rows(&s, READ).len(), 3);
        lake.lock().unwrap().restrictions = Some(json!({"required-row-filter": up_to(2)}));
        refused(&s, sql);
        assert_eq!(posts(&server), 0, "{sql}");
    }
}

/// `rewrite_data_files` sends its first commit on the answer it was planned with (kept for 30 seconds, as for a read).
/// When that conflicts, it reads the table again, and does not go on once the catalog has restrictions.
#[test]
fn a_rewrite_does_not_go_on_over_a_table_restricted_since() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    // One look at the table after the conflict, not four with waits between them.
    lake.lock().unwrap().metadata["properties"]["commit.status-check.num-retries"] = json!("0");
    let (other, moved) = fork(&lake);
    run(
        &writer(&other),
        "INSERT INTO lake.db.t SELECT * FROM lake.db.t",
    )
    .unwrap();
    let s = writer(&server);
    assert_eq!(rows(&s, READ).len(), 3);
    let after = moved.lock().unwrap().version();
    {
        let mut lake = lake.lock().unwrap();
        lake.overtake(&moved.lock().unwrap());
        lake.restrictions = Some(json!({"required-row-filter": up_to(2)}));
    }
    let sql = "CALL lake.system.rewrite_data_files(table => 'db.t', options => map('rewrite-all', 'true'))";
    let text = run(&s, sql).map(|_| ()).unwrap_err().to_string();
    assert!(text.contains("read restrictions"), "{text}");
    silent(sql, &text);
    assert_eq!(posts(&server), 1);
    assert!(lake.lock().unwrap().version() == after);
}

/// A commit whose outcome is unknown is looked for in the table before it is sent again. When that look finds
/// restrictions the write was not planned with, it is not sent again: the write ends as unknown.
#[test]
fn an_uncertain_commit_is_not_sent_again_to_a_table_restricted_since() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[Fault::Unavailable]);
    lake.lock().unwrap().metadata["properties"]["commit.status-check.num-retries"] = json!("0");
    let s = writer(&server);
    assert_eq!(rows(&s, READ).len(), 3);
    lake.lock().unwrap().restrictions = Some(json!({"required-row-filter": up_to(2)}));
    let before = lake.lock().unwrap().version();
    let sql = "CALL lake.system.rewrite_data_files(table => 'db.t', options => map('rewrite-all', 'true'))";
    let e = run(&s, sql).map(|_| ()).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitStateUnknown,
        "{e}"
    );
    let text = e.to_string();
    assert!(text.contains("read restrictions"), "{text}");
    silent(sql, &text);
    assert_eq!(posts(&server), 1);
    assert!(lake.lock().unwrap().version() == before);
}

/// The same when that look is refused for a location: the locations are checked before the restrictions are looked at,
/// so the refusal may hide them.
#[test]
fn an_uncertain_commit_is_not_sent_again_to_a_table_whose_location_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[Fault::Unavailable]);
    lake.lock().unwrap().metadata["properties"]["commit.status-check.num-retries"] = json!("0");
    let s = writer(&server);
    assert_eq!(rows(&s, READ).len(), 3);
    let before = {
        let mut lake = lake.lock().unwrap();
        lake.restrictions = Some(json!({"required-row-filter": up_to(2)}));
        lake.metadata["location"] = json!("s3://key:secret@elsewhere/t");
        lake.version()
    };
    let sql = "CALL lake.system.rewrite_data_files(table => 'db.t', options => map('rewrite-all', 'true'))";
    let e = run(&s, sql).map(|_| ()).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitStateUnknown,
        "{e}"
    );
    let text = e.to_string();
    assert!(text.contains("returned a location"), "{text}");
    assert!(!text.contains("elsewhere"), "{text}");
    silent(sql, &text);
    assert_eq!(posts(&server), 1);
    assert!(lake.lock().unwrap().version() == before);
}

/// Push ingest into a restricted table only adds rows: its offsets and its second commit work, and the writer sees of
/// the pushed rows what the restrictions allow.
#[test]
fn a_restricted_table_takes_push_ingest() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    lake.lock().unwrap().restrictions = Some(json!({
        "required-row-filter": up_to(2),
        "required-column-projections": masked("mask-alphanum"),
    }));
    let s = writer(&server);
    let batch = |id: i64, name: &str| {
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![id]));
        let names: ArrayRef = Arc::new(StringArray::from(vec![name]));
        RecordBatch::try_from_iter([("id", ids), ("name", names)]).unwrap()
    };
    let target = || PushTarget {
        catalog: Some("lake".to_owned()),
        schema: Some("db".to_owned()),
        table: "t".to_owned(),
        stream: "a".to_owned(),
    };
    block_on(async {
        let schema = batch(0, "").schema();
        let mut push = s
            .open_push(target(), Arc::clone(&schema), PushStart::New)
            .await
            .unwrap();
        for (offset, id, name) in [(1, 0, "new"), (2, 9, "new")] {
            let group = futures::stream::iter([Ok((batch(id, name), offset))]);
            assert_eq!(push.append(group).await.unwrap(), 1);
        }
        drop(push);
        let again = s
            .open_push(target(), schema, PushStart::Resume)
            .await
            .unwrap();
        assert_eq!(again.committed(), Some(2));
    });
    assert_eq!(posts(&server), 2);
    run(&s, "REFRESH TABLE lake.db.t").unwrap();
    assert_eq!(rows(&s, READ), pairs(&[(0, "xxx"), (1, "x"), (2, "x")]));
    // Both rows are in the table, for a reader without restrictions.
    lake.lock().unwrap().restrictions = None;
    assert_eq!(rows(&writer(&server), READ).len(), 5);
}
