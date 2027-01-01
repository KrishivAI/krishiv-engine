// SPDX-License-Identifier: Apache-2.0
//! Which changes of a source's schema a view can stay incremental over (§2): the columns its plan reads, given
//! to the connector's walk over the source's commits.

use std::path::Path;

use krishiv_common::error::KrishivError;
use krishiv_connectors_delta::mv::source::SourceChange;
use krishiv_plan::plan_fingerprint;

use crate::mv::refresh::source_marks;
use crate::session::{QueryEnv, Session};

fn block_on<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn run(session: &Session, text: &str) {
    let done: Result<_, KrishivError> =
        block_on(async { session.sql(text).await?.collect().await });
    done.unwrap_or_else(|e| panic!("{text}: {e}"));
}

/// The changes `statements` make to a source, for a view of `query` that read it before them, and whether the
/// query still has the fingerprint it had.
fn change_after(query: &str, statements: &[&str]) -> (SourceChange, bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("t");
    let session = Session::new().unwrap();
    run(
        &session,
        &format!(
            "CREATE TABLE t (a INT, b INT, s STRUCT<x: INT, y: INT>) USING delta LOCATION '{}'",
            root.display()
        ),
    );
    run(
        &session,
        "ALTER TABLE t SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
    );
    run(
        &session,
        "INSERT INTO t VALUES (1, 2, named_struct('x', 3, 'y', 4))",
    );
    let (before, mark) = block_on(async {
        let frame = session.sql(query).await.unwrap();
        let analysis = frame.analysis().await.unwrap();
        let (plan, env) = (&analysis.analyzed.plan, &analysis.env);
        let versions = env.catalog.delta_versions(plan.root()).await.unwrap();
        let marks = source_marks(&versions.unwrap()).unwrap();
        let fp = plan_fingerprint(plan, env.analysis.profile, &env.analysis.conf);
        (fp, marks.into_values().next().unwrap())
    });
    for statement in statements {
        run(&session, statement);
    }
    block_on(async {
        let frame = session.sql(query).await.unwrap();
        let analysis = frame.analysis().await.unwrap();
        let (plan, env) = (&analysis.analyzed.plan, &analysis.env);
        let fp = plan_fingerprint(plan, env.analysis.profile, &env.analysis.conf);
        let read = env.catalog.delta_columns_read(plan).await.unwrap();
        assert_eq!(read.len(), 1);
        let columns = read.into_values().next().unwrap().columns;
        let change = table(env, &root)
            .source_changes(mark.version, None, &mark.table_id, columns.as_ref())
            .await
            .unwrap()
            .change;
        (change, fp == before)
    })
}

/// The source at `root`, read through `env`: the reads are cancelled when `env` is dropped.
fn table(env: &QueryEnv, root: &Path) -> krishiv_connectors_delta::mv::DeltaMvTable {
    let source = crate::table_commands::delta_source(root.to_str().unwrap());
    env.catalog.delta.mv_table(&source).unwrap()
}

#[test]
fn columns_the_view_does_not_read_may_come_go_and_be_renamed() {
    let q = "SELECT a FROM t WHERE a > 0";
    for statement in [
        "ALTER TABLE t ADD COLUMNS (z INT)",
        "ALTER TABLE t DROP COLUMN b",
        "ALTER TABLE t RENAME COLUMN b TO c",
        "ALTER TABLE t DROP COLUMN s.x",
    ] {
        let after = change_after(q, &[statement]);
        assert_eq!(after, (SourceChange::Unchanged, true), "{statement}");
    }
    let added = [
        "ALTER TABLE t ADD COLUMNS (z INT)",
        "INSERT INTO t VALUES (5, 6, NULL, 7)",
    ];
    assert_eq!(change_after(q, &added), (SourceChange::Appended, true));
}

#[test]
fn a_column_read_only_in_a_filter_or_a_subquery_is_read() {
    let replaced = [
        "ALTER TABLE t DROP COLUMN b",
        "ALTER TABLE t ADD COLUMNS (b INT)",
    ];
    // The plan alone does not show it: the new column has the old one's name and type. Only a plan that reads the
    // table twice changes, since the fingerprint counts every column of a second read of one table.
    for (q, plan_stays) in [
        ("SELECT a FROM t WHERE b > 0", true),
        ("SELECT a FROM t WHERE a IN (SELECT b FROM t)", false),
        ("SELECT count(*) FROM t GROUP BY b", true),
    ] {
        let after = change_after(q, &replaced);
        assert_eq!(after, (SourceChange::SchemaChanged, plan_stays), "{q}");
    }
}

#[test]
fn swapped_names_are_a_schema_change() {
    let swap = [
        "ALTER TABLE t RENAME COLUMN a TO tmp",
        "ALTER TABLE t RENAME COLUMN b TO a",
        "ALTER TABLE t RENAME COLUMN tmp TO b",
    ];
    let after = change_after("SELECT a FROM t", &swap);
    assert_eq!(after, (SourceChange::SchemaChanged, true));
}

#[test]
fn a_struct_is_read_whole_and_a_star_over_a_new_column_is_another_plan() {
    let (change, _) = change_after("SELECT s.y FROM t", &["ALTER TABLE t DROP COLUMN s.x"]);
    assert_eq!(change, SourceChange::SchemaChanged);
    let (_, same_plan) = change_after("SELECT * FROM t", &["ALTER TABLE t ADD COLUMNS (z INT)"]);
    assert!(!same_plan);
}
