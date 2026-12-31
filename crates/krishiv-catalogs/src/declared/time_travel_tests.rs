// SPDX-License-Identifier: Apache-2.0
//! Versions of a declared Iceberg table read through a session (I1): selectors in the name, `AS OF` clauses and
//! Iceberg's read options over a fake REST catalog, whose table has the branches `main` (3 rows) and `b` and the tag
//! `x` (both at the first snapshot, 2 rows).

use std::sync::Arc;

use futures::executor::block_on;
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, PolicyVersion, Principal, Privilege, Securable, SparkProfile,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};

use super::IcebergRestFactory;
use super::read_tests::{pairs, rows, session, session_as};
use super::tests::path;
use crate::iceberg_rest::test_server::{Reply, Server, serve};

/// 2100-01-01 in milliseconds, after every snapshot.
const LATER_MS: &str = "4102444800000";

struct Lake {
    _dir: tempfile::TempDir,
    server: Server,
    first: i64,
}

/// `table` with the refs of the module docs.
fn with_refs(mut table: WrittenTable) -> WrittenTable {
    let (first, last) = (table.snapshots[0], table.snapshots[1]);
    table.metadata["refs"] = serde_json::json!({
        "main": {"snapshot-id": last, "type": "branch"},
        "b": {"snapshot-id": first, "type": "branch"},
        "x": {"snapshot-id": first, "type": "tag"},
    });
    table
}

/// A catalog serving `db.t`, and the same table as `<name>` of the namespace `db.t` for each of `nested`.
fn lake(nested: &'static [&'static str]) -> Lake {
    let dir = tempfile::tempdir().unwrap();
    let table = with_refs(write_table(dir.path()).unwrap());
    let first = table.snapshots[0];
    let load = serde_json::json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {},
    })
    .to_string();
    let server = serve(move |r| {
        let p = path(r);
        let is_nested = p
            .strip_prefix("/v1/namespaces/db%1Ft/tables/")
            .is_some_and(|name| nested.contains(&name));
        match p {
            "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
            "/v1/namespaces/db/tables/t" => Reply::Json(200, load.clone()),
            _ if is_nested => Reply::Json(200, load.clone()),
            _ => Reply::Json(
                404,
                r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#
                    .into(),
            ),
        }
    });
    Lake {
        _dir: dir,
        server,
        first,
    }
}

fn error(s: &Session, sql: &str) -> KrishivError {
    match block_on(async { s.sql(sql).await?.collect().await }) {
        Ok(_) => panic!("{sql} succeeded"),
        Err(e) => e,
    }
}

fn old() -> Vec<(i64, String)> {
    pairs(&[(1, "a"), (2, "b")])
}

fn current() -> Vec<(i64, String)> {
    pairs(&[(1, "a"), (2, "b"), (3, "c")])
}

fn loads(server: &Server, table: &str) -> usize {
    server.seen().iter().filter(|r| path(r) == table).count()
}

#[test]
fn a_selector_in_the_name_reads_its_version() {
    let lake = lake(&[]);
    for profile in [SparkProfile::V3_5, SparkProfile::V4_0, SparkProfile::V4_1] {
        let s = session_as(&lake.server, profile);
        for (selector, expected) in [
            ("branch_main".to_owned(), current()),
            ("branch_b".to_owned(), old()),
            ("tag_x".to_owned(), old()),
            (format!("snapshot_id_{}", lake.first), old()),
            (format!("at_timestamp_{LATER_MS}"), current()),
        ] {
            let q = format!("SELECT id, name FROM lake.db.t.{selector}");
            assert_eq!(rows(&s, &q), expected, "{profile:?} {q}");
        }
        for selector in ["branch_none", "snapshot_id_1", "at_timestamp_1"] {
            let q = format!("SELECT id, name FROM lake.db.t.{selector}");
            let e = error(&s, &q);
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivTimeTravelNotFound,
                "{profile:?} {q}: {e}"
            );
        }
        // Selectors are case-sensitive, and other names are names.
        for name in ["BRANCH_b", "snapshot_id_", "snapshot_id_1x", "other"] {
            let q = format!("SELECT id, name FROM lake.db.t.{name}");
            let e = error(&s, &q);
            assert_eq!(
                e.error_class(),
                ErrorClass::TableOrViewNotFound,
                "{profile:?} {q}: {e}"
            );
        }
    }
    // A missing tag makes the name no table before Spark 4.1, and is a missing ref from there on.
    for (profile, class) in [
        (SparkProfile::V4_0, ErrorClass::TableOrViewNotFound),
        (SparkProfile::V4_1, ErrorClass::KrishivTimeTravelNotFound),
    ] {
        let s = session_as(&lake.server, profile);
        let e = error(&s, "SELECT id, name FROM lake.db.t.tag_none");
        assert_eq!(e.error_class(), class, "{profile:?}: {e}");
    }
}

#[test]
fn an_as_of_clause_reads_a_snapshot_a_branch_or_a_tag() {
    let lake = lake(&[]);
    let s = session(&lake.server, None);
    for (clause, expected) in [
        (format!("VERSION AS OF {}", lake.first), old()),
        ("VERSION AS OF 'b'".to_owned(), old()),
        ("VERSION AS OF 'x'".to_owned(), old()),
        ("VERSION AS OF 'main'".to_owned(), current()),
        (
            "TIMESTAMP AS OF '2100-01-01 00:00:00'".to_owned(),
            current(),
        ),
    ] {
        let q = format!("SELECT id, name FROM lake.db.t {clause}");
        assert_eq!(rows(&s, &q), expected, "{q}");
    }
    let e = error(&s, "SELECT id FROM lake.db.t VERSION AS OF 'none'");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivTimeTravelNotFound,
        "{e}"
    );
}

#[test]
fn a_selector_with_a_clause_is_refused_with_icebergs_message() {
    let lake = lake(&[]);
    for (profile, selector, message) in [
        (
            SparkProfile::V4_0,
            "branch_b",
            "Cannot do time-travel based on both table identifier and AS OF",
        ),
        (
            SparkProfile::V4_1,
            "branch_b",
            "Can't time travel in branch",
        ),
        (
            SparkProfile::V4_1,
            "tag_x",
            "Can't time travel using selector and Spark time travel spec at the same time",
        ),
    ] {
        let s = session_as(&lake.server, profile);
        let q = format!(
            "SELECT id FROM lake.db.t.{selector} VERSION AS OF {}",
            lake.first
        );
        let e = error(&s, &q);
        assert!(e.to_string().contains(message), "{profile:?} {q}: {e}");
    }
}

#[test]
fn the_ref_options_follow_the_spark_version() {
    let lake = lake(&[]);
    let q = |opt: &str, v: &str| format!("SELECT id, name FROM lake.db.t WITH ('{opt}' = '{v}')");
    let legacy = session_as(&lake.server, SparkProfile::V3_5);
    assert_eq!(rows(&legacy, &q("branch", "b")), old());
    assert_eq!(rows(&legacy, &q("tag", "x")), old());
    let s = session(&lake.server, None);
    assert_eq!(rows(&s, &q("branch", "b")), old());
    let e = error(&s, &q("tag", "x"));
    assert!(e.to_string().contains("is no longer supported"), "{e}");
}

/// Each side of a join reads its own version, whichever way the versions are written, and the catalog is asked for
/// the table once.
#[test]
fn one_query_reads_several_versions_of_a_table() {
    let lake = lake(&[]);
    let s = session(&lake.server, None);
    let anti = |right: &str| {
        format!(
            "SELECT a.id, a.name FROM lake.db.t a LEFT ANTI JOIN lake.db.{right} b ON a.id = b.id"
        )
    };
    for right in [
        "t.branch_b".to_owned(),
        "t VERSION AS OF 'b'".to_owned(),
        "t WITH ('branch' = 'b')".to_owned(),
        format!("t VERSION AS OF {}", lake.first),
    ] {
        let q = anti(&right);
        assert_eq!(rows(&s, &q), pairs(&[(3, "c")]), "{q}");
    }
    // `t` and its main branch are the same rows.
    assert_eq!(rows(&s, &anti("t.branch_main")), pairs(&[]));
    // Three spellings of one branch.
    let q = "SELECT id, name FROM lake.db.t.branch_b \
             UNION ALL SELECT id, name FROM lake.db.t VERSION AS OF 'b' \
             UNION ALL SELECT id, name FROM lake.db.t WITH ('branch' = 'b')";
    let mut thrice = [old(), old(), old()].concat();
    thrice.sort();
    assert_eq!(rows(&s, q), thrice);
    assert_eq!(loads(&lake.server, "/v1/namespaces/db/tables/t"), 1);
}

/// The same text with another version is another query, for the plan caches as well.
#[test]
fn cached_plans_keep_versions_apart() {
    let lake = lake(&[]);
    let s = session(&lake.server, None);
    for _ in 0..2 {
        assert_eq!(rows(&s, "SELECT id, name FROM lake.db.t"), current());
        assert_eq!(rows(&s, "SELECT id, name FROM lake.db.t.branch_b"), old());
        assert_eq!(
            rows(&s, "SELECT id, name FROM lake.db.t VERSION AS OF 'x'"),
            old()
        );
        assert_eq!(
            rows(&s, "SELECT id, name FROM lake.db.t.branch_main"),
            current()
        );
    }
}

/// Iceberg looks the full name up first: a real table named as a metadata table or a selector is that table.
#[test]
fn a_real_table_wins_over_a_metadata_table_or_a_selector() {
    let lake = lake(&["files", "branch_b"]);
    let s = session(&lake.server, None);
    assert_eq!(rows(&s, "SELECT id, name FROM lake.db.t.files"), current());
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t.branch_b"),
        current()
    );
    assert_eq!(rows(&s, "SELECT id, name FROM lake.db.t.tag_x"), old());
}

/// Denies reading the table `db.t` and allows everything else.
struct NotT;

impl AccessPolicy for NotT {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let denied = matches!(
            securable,
            Securable::Table(t) if t.name == "t" && t.namespace == ["db"]
        );
        Box::pin(async move {
            Ok(if denied {
                AccessDecision::Deny {
                    reason: "db.t is closed".to_owned(),
                }
            } else {
                AccessDecision::Allow
            })
        })
    }
}

/// A version of a table is that table to a policy, and a refusal says the same whether or not the version exists.
#[test]
fn a_selector_is_authorized_as_its_base_table() {
    let lake = lake(&[]);
    for profile in [SparkProfile::V4_0, SparkProfile::V4_3] {
        let setup = CatalogSetup::new(DeclMode::Embedded)
            .factory(Arc::new(IcebergRestFactory))
            .setting("krishiv.catalog.lake.type", "iceberg-rest")
            .setting("krishiv.catalog.lake.uri", lake.server.base.as_str())
            .setting("krishiv.catalog.lake.storage", "allowed-prefixes");
        let s = Session::builder()
            .profile(profile)
            .runtime(EngineRuntime::builder().catalogs(setup).build().unwrap())
            .access_policy(Arc::new(NotT))
            .build()
            .unwrap();
        for table in [
            "t",
            "t.branch_b",
            "t.branch_none",
            "t.tag_x",
            "t.tag_none",
            "t.snapshot_id_1",
            "t.files",
            "t.FILES.branch_none",
            "t VERSION AS OF 'b'",
            "t VERSION AS OF 'none'",
            "t WITH ('branch' = 'none')",
        ] {
            let e = error(&s, &format!("SELECT id FROM lake.db.{table}"));
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivInsufficientPermissions,
                "{profile:?} {table}: {e}"
            );
            assert!(!e.to_string().contains("none"), "{profile:?} {table}: {e}");
        }
    }
}
