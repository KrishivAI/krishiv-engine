// SPDX-License-Identifier: Apache-2.0
//! `DELETE`, `UPDATE` and `MERGE INTO` a declared Iceberg REST table through SQL (W1 step 3,
//! design `0.4-commit-protocol` §3, §12.3): the fake catalog of `write_tests.rs` applies each
//! commit, and the rows are read back. A `DELETE` the table takes whole from metadata commits
//! Iceberg's `delete` (Spark's `canDeleteWhere`); one that matches part of a file rewrites the
//! files it touches.

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;

use super::read_tests::{pairs, rows, session_under};
use super::tests::path;
use super::write_tests::catalog;
use crate::iceberg_rest::test_server::Server;

/// An embedded session with the writable declared catalog `lake` on `server`.
fn writable(server: &Server) -> Session {
    writable_under(server, None)
}

/// [`writable`] under the access policy `policy`.
fn writable_under(
    server: &Server,
    policy: Option<std::sync::Arc<dyn krishiv_session::AccessPolicy>>,
) -> Session {
    session_under(
        policy,
        krishiv_session::catalog_decl::DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    )
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(|_| ())
}

/// The `operation` of each snapshot the catalog was sent, in order.
fn operations(server: &Server) -> Vec<String> {
    server
        .seen()
        .iter()
        .filter(|s| s.method == "POST" && path(s) == "/v1/namespaces/db/tables/t")
        .flat_map(|s| {
            let body: serde_json::Value = serde_json::from_str(&s.body).unwrap();
            body["updates"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|u| u["action"] == "add-snapshot")
                .map(|u| {
                    u["snapshot"]["summary"]["operation"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn read_back(s: &Session) -> Vec<(i64, String)> {
    rows(s, "SELECT id, name FROM lake.db.t ORDER BY id")
}

/// The test table's files are `(1, 'a'), (2, 'b')` and `(3, 'c')`. `id >= 3` takes the second
/// file whole by its column bounds: one `delete` commit, no file read or written. `id = 1` matches
/// part of the first file, so it is rewritten (`overwrite`). No condition takes every file whole.
#[test]
fn delete_from_a_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, "DELETE FROM lake.db.t WHERE id >= 3").unwrap();
    assert_eq!(read_back(&s), pairs(&[(1, "a"), (2, "b")]));
    assert_eq!(operations(&server), ["delete"]);
    run(&s, "DELETE FROM lake.db.t WHERE id = 1").unwrap();
    assert_eq!(read_back(&s), pairs(&[(2, "b")]));
    assert_eq!(operations(&server), ["delete", "overwrite"]);
    run(&s, "DELETE FROM lake.db.t").unwrap();
    assert_eq!(read_back(&s), pairs(&[]));
    assert_eq!(operations(&server), ["delete", "overwrite", "delete"]);
}

/// `UPDATE` rewrites the file it touches. `MERGE INTO` an Iceberg table is not built yet (Spark's
/// own multiple-match rule): it is refused before anything is written.
#[test]
fn update_rewrites_and_merge_is_refused_on_a_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, "UPDATE lake.db.t SET name = 'z' WHERE id = 1").unwrap();
    assert_eq!(read_back(&s), pairs(&[(1, "z"), (2, "b"), (3, "c")]));
    assert_eq!(operations(&server), ["overwrite"]);
    let e = run(
        &s,
        "MERGE INTO lake.db.t t USING (SELECT 2L AS id, 'y' AS name) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = s.name \
         WHEN NOT MATCHED THEN INSERT *",
    )
    .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert_eq!(read_back(&s), pairs(&[(1, "z"), (2, "b"), (3, "c")]));
    assert_eq!(operations(&server), ["overwrite"]);
}

/// A declared catalog without `option.write` has no row-level table: Spark's refusal of a v2
/// table without the capability.
#[test]
fn dml_into_a_read_only_declared_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = super::read_tests::session(&server, None);
    for sql in [
        "DELETE FROM lake.db.t WHERE id = 1",
        "UPDATE lake.db.t SET name = 'z'",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            "{sql}: {e}"
        );
    }
    let e = run(&s, "DELETE FROM lake.db.missing WHERE id = 1").unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
}

/// A condition with a subquery never takes the metadata-only path: the subquery is a join by the
/// time the condition is bound, so any `Filter` of the plan is only part of it (first statement)
/// or a condition on another table (second). Neither statement matches a row. The filter that would be
/// taken is `true` in both: the fixture's files have no bounds that decide anything else.
#[test]
fn a_delete_with_a_subquery_in_its_condition_is_never_metadata_only() {
    for condition in [
        "true AND id IN (SELECT 99L)",
        "id IN (SELECT id FROM s WHERE true)",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let table = write_table(dir.path()).unwrap();
        let (server, _lake) = catalog(&table, &[]);
        let s = writable(&server);
        run(&s, "CREATE TEMPORARY VIEW s AS SELECT 99L AS id").unwrap();
        run(&s, &format!("DELETE FROM lake.db.t WHERE {condition}")).unwrap();
        assert_eq!(
            read_back(&s),
            pairs(&[(1, "a"), (2, "b"), (3, "c")]),
            "{condition}"
        );
        assert!(
            operations(&server).iter().all(|op| op == "overwrite"),
            "{condition}: {:?}",
            operations(&server)
        );
    }
}

/// Every privilege allowed; `Select` on the table `src` only through a row filter (E14).
struct GuardedSource;

impl krishiv_session::AccessPolicy for GuardedSource {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        securable: &'a krishiv_session::Securable,
        privilege: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<krishiv_session::AccessDecision, KrishivError>>
    {
        use krishiv_session::{AccessDecision, Privilege, Securable};
        let guarded = privilege == Privilege::Select
            && matches!(securable, Securable::Table(t) if t.name == "src");
        let decision = if guarded {
            AccessDecision::AllowWith(krishiv_plan::analyzer::RowColumnPolicy {
                row_filter: None,
                column_masks: std::collections::BTreeMap::new(),
            })
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// Rows read through a row filter or masks are never copied into a declared catalog's table, by a
/// statement or by the `DataFrame` writer, and nothing is committed.
#[test]
fn a_write_of_guarded_rows_to_a_declared_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable_under(&server, Some(std::sync::Arc::new(GuardedSource)));
    let batch = arrow_array::RecordBatch::try_from_iter([
        (
            "id",
            std::sync::Arc::new(arrow_array::Int64Array::from(vec![7])) as arrow_array::ArrayRef,
        ),
        (
            "name",
            std::sync::Arc::new(arrow_array::StringArray::from(vec!["g"])),
        ),
    ])
    .unwrap();
    for name in ["src", "open"] {
        s.register_batches(name, batch.schema(), vec![batch.clone()])
            .unwrap();
    }
    let denied = |r: Result<(), KrishivError>, what: &str| {
        let e = r.expect_err(what);
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{what}: {e}"
        );
    };
    for sql in [
        "INSERT INTO lake.db.t SELECT id, name FROM src",
        "INSERT OVERWRITE lake.db.t SELECT id, name FROM src",
        "INSERT INTO lake.db.t SELECT id, name FROM open WHERE id IN (SELECT id FROM src)",
    ] {
        denied(run(&s, sql), sql);
    }
    let written = block_on(async {
        s.sql("SELECT id, name FROM src")
            .await?
            .write()
            .insert_into("lake.db.t")
            .await
    });
    denied(written.map(|_| ()), "DataFrame insert_into");
    assert!(operations(&server).is_empty());
    // The same write of an open table is taken.
    run(&s, "INSERT INTO lake.db.t SELECT id, name FROM open").unwrap();
    assert_eq!(operations(&server), ["append"]);
}
