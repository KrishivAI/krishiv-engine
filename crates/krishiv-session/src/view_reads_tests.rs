// SPDX-License-Identifier: Apache-2.0
//! `AnalyzedPlan::view_reads` (ADR 0075): the base tables a query reads through views, with the views each is
//! read through, and that a table behind a definer view is named to nobody who may not see it.

use std::sync::Arc;

use futures::executor::block_on;
use krishiv_plan::analyzer::views::ViewRead;
use krishiv_plan::analyzer::{AnalyzedPlan, Securable, TableIdent};

use crate::{EngineRuntime, Session};

fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn analyzed(s: &Session, sql: &str) -> Arc<AnalyzedPlan> {
    let df = block_on(s.sql(sql)).unwrap_or_else(|e| panic!("{sql}: {e}"));
    Arc::clone(&block_on(df.analysis()).unwrap().analyzed)
}

/// A temporary view (a name only) as `~v`, any other relation by its last name part.
fn short(t: &TableIdent) -> String {
    if t.catalog.is_empty() && t.namespace.is_empty() {
        format!("~{}", t.name)
    } else {
        t.name.clone()
    }
}

/// A read as `table < innermost view < ... < outermost view`, ` (definer)` when one of them is.
fn show(r: &ViewRead) -> String {
    let mut text = short(&r.table);
    for v in r.via.iter().rev() {
        text.push_str(" < ");
        text.push_str(&short(v));
    }
    if r.definer {
        text.push_str(" (definer)");
    }
    text
}

fn reads(s: &Session, sql: &str) -> Vec<String> {
    let mut out: Vec<String> = analyzed(s, sql).view_reads.iter().map(show).collect();
    out.sort();
    out
}

/// `base` and `other`, and views over them of each kind, nested in each other.
fn session() -> Session {
    let s = Session::new().unwrap();
    for sql in [
        "CREATE TABLE base (a INT, b INT)",
        "CREATE TABLE other (a INT, x INT)",
        "CREATE VIEW inv SQL SECURITY INVOKER AS SELECT a, b FROM base",
        "CREATE VIEW def SQL SECURITY DEFINER AS SELECT a, b FROM base",
        "CREATE VIEW def_inv SQL SECURITY DEFINER AS SELECT a FROM inv",
        "CREATE VIEW inv_def SQL SECURITY INVOKER AS SELECT a FROM def",
        "CREATE TEMPORARY VIEW tv AS SELECT base.a, x FROM base JOIN other ON base.a = other.a",
        "CREATE TEMPORARY VIEW tdef AS SELECT a FROM def",
    ] {
        run(&s, sql);
    }
    s
}

#[test]
fn a_table_is_reported_with_the_views_it_is_read_through() {
    let s = session();
    for (sql, expected) in [
        ("SELECT * FROM inv", vec!["base < inv"]),
        ("SELECT * FROM def", vec!["base < def (definer)"]),
        (
            "SELECT * FROM def_inv",
            vec!["base < inv < def_inv (definer)"],
        ),
        (
            "SELECT * FROM inv_def",
            vec!["base < def < inv_def (definer)"],
        ),
        ("SELECT * FROM tv", vec!["base < ~tv", "other < ~tv"]),
        ("SELECT * FROM tdef", vec!["base < def < ~tdef (definer)"]),
        // Two paths to one table are two entries; two reads through one path are one.
        (
            "SELECT * FROM inv, def",
            vec!["base < def (definer)", "base < inv"],
        ),
        (
            "SELECT * FROM inv x JOIN inv y ON x.a = y.a",
            vec!["base < inv"],
        ),
        // A view read in a subquery expression.
        (
            "SELECT * FROM other WHERE a IN (SELECT a FROM inv)",
            vec!["base < inv"],
        ),
        // No view, no entry.
        ("SELECT * FROM base", vec![]),
        ("SELECT 1", vec![]),
    ] {
        assert_eq!(reads(&s, sql), expected, "{sql}");
    }
}

/// The table is named as the securable of a direct read is, and a stored view by its full name.
#[test]
fn the_names_are_the_securables_names() {
    let s = session();
    let direct = analyzed(&s, "SELECT * FROM base");
    let through = analyzed(&s, "SELECT * FROM inv");
    let [read] = through.view_reads.as_slice() else {
        panic!("{} reads", through.view_reads.len());
    };
    let table = Securable::Table(read.table.clone());
    assert!(direct.securables.iter().any(|u| u.securable == table));
    let view = Securable::View(read.via[0].clone());
    assert!(through.securables.iter().any(|u| u.securable == view));
}

/// A table read both directly and through a definer view: the direct read stays a securable only, the read
/// through the view is an entry.
#[test]
fn a_direct_read_beside_a_definer_view_is_no_view_read() {
    let s = session();
    let a = analyzed(&s, "SELECT * FROM base JOIN def ON base.a = def.a");
    let shown: Vec<String> = a.view_reads.iter().map(show).collect();
    assert_eq!(shown, ["base < def (definer)"]);
    let table = Securable::Table(a.view_reads[0].table.clone());
    assert!(a.securables.iter().any(|u| u.securable == table));
    // Through the view alone the caller is asked nothing about the table.
    let alone = analyzed(&s, "SELECT * FROM def");
    assert!(!alone.securables.iter().any(|u| u.securable == table));
}

/// A view whose query repeats a column name is inlined with a second alias node: one step, not two.
#[test]
fn a_view_with_renamed_columns_is_one_step() {
    let s = session();
    run(&s, "CREATE VIEW ren (p, q) AS SELECT a, a FROM base");
    assert_eq!(reads(&s, "SELECT * FROM ren"), ["base < ren"]);
}

#[test]
fn a_global_temporary_view_has_a_name_only() {
    let s = session();
    run(&s, "CREATE GLOBAL TEMPORARY VIEW gv AS SELECT a FROM base");
    assert_eq!(reads(&s, "SELECT * FROM global_temp.gv"), ["base < ~gv"]);
}

/// A view a SQL function's body reads.
#[test]
fn a_view_read_in_a_function_body_is_reported() {
    let s = session();
    run(
        &s,
        "CREATE FUNCTION top_a() RETURNS INT RETURN (SELECT max(a) FROM inv)",
    );
    assert_eq!(reads(&s, "SELECT top_a()"), ["base < inv"]);
}

fn metric_view(s: &Session, name: &str, source: &str) {
    run(
        s,
        &format!(
            "CREATE VIEW {name} WITH METRICS LANGUAGE YAML AS $$\nversion: 0.1\nsource: {source}\n\
             dimensions:\n  - name: a\n    expr: a\nmeasures:\n  - name: total\n    expr: sum(b)\n$$"
        ),
    );
}

/// A metric view leaves no alias node in the plan; its reads are still reported, also inside a view and over one.
#[test]
fn a_metric_view_is_a_step_of_the_path() {
    let s = session();
    metric_view(&s, "mv", "base");
    metric_view(&s, "mv_inv", "inv");
    metric_view(&s, "mv_def", "def");
    run(
        &s,
        "CREATE VIEW over_mv AS SELECT a, measure(total) AS t FROM mv GROUP BY a",
    );
    for (sql, expected) in [
        (
            "SELECT a, measure(total) FROM mv GROUP BY a",
            vec!["base < mv"],
        ),
        (
            "SELECT a, measure(total) FROM mv_inv GROUP BY a",
            vec!["base < inv < mv_inv"],
        ),
        (
            "SELECT a, measure(total) FROM mv_def GROUP BY a",
            vec!["base < def < mv_def (definer)"],
        ),
        ("SELECT * FROM over_mv", vec!["base < mv < over_mv"]),
    ] {
        assert_eq!(reads(&s, sql), expected, "{sql}");
    }
}

/// The list survives a change of the plan, and is part of the analysis' equality.
#[test]
fn with_plan_keeps_the_reads() {
    let a = analyzed(&session(), "SELECT * FROM inv");
    let same = (*a).clone().with_plan(a.plan.clone());
    assert_eq!(same.view_reads, a.view_reads);
    assert!(same == *a);
    let mut other = same;
    other.view_reads.clear();
    assert!(other != *a);
}

#[test]
fn debug_output_hides_every_name() {
    let a = analyzed(&session(), "SELECT * FROM def");
    let text = format!("{:?}", a.view_reads);
    assert_eq!(text, "[ViewRead { .. }]");
}

/// Sessions of one runtime under one `grants` provider: root owns `hidden_base`, ana may read it and owns the
/// definer view `dv` over it, bob may read `dv` only.
struct World {
    rt: Arc<EngineRuntime>,
    grants: Arc<crate::grants::Grants>,
    warehouse: tempfile::TempDir,
}

impl World {
    fn new(history: &std::path::Path) -> Self {
        let w = Self {
            rt: EngineRuntime::builder()
                .config("krishiv.history.path", history.to_str().unwrap())
                .build()
                .unwrap(),
            grants: crate::grants::Grants::new(Arc::new(crate::grants::MemoryGrantStore::new())),
            warehouse: tempfile::tempdir().unwrap(),
        };
        let (root, ana) = (w.session("root", true), w.session("ana", false));
        for sql in [
            "CREATE TABLE hidden_base USING parquet AS SELECT 1 AS id",
            "GRANT CREATE ON SCHEMA default TO user:ana",
            "GRANT SELECT ON TABLE hidden_base TO user:ana",
        ] {
            run(&root, sql);
        }
        run(
            &ana,
            "CREATE VIEW dv SQL SECURITY DEFINER AS SELECT id FROM hidden_base",
        );
        run(&ana, "GRANT SELECT ON VIEW dv TO user:bob");
        w
    }

    fn session(&self, who: &str, admin: bool) -> Session {
        let policy = Arc::new(crate::grants::GrantsPolicy::new(
            Arc::clone(&self.grants),
            Arc::new(crate::AllowAll),
            admin,
        ));
        Session::builder()
            .runtime(Arc::clone(&self.rt))
            .principal(crate::Principal::new(who, crate::PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn crate::AccessPolicy>)
            .grants(policy)
            .config(
                "spark.sql.warehouse.dir",
                self.warehouse.path().to_str().unwrap(),
            )
            .build()
            .unwrap()
    }
}

/// Everything `f` logs, at every level.
fn logged(f: impl FnOnce()) -> String {
    #[derive(Clone, Default)]
    struct Buffer(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buffer = Buffer::default();
    let writer = buffer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    let bytes = buffer.0.lock().unwrap().clone();
    String::from_utf8(bytes).unwrap()
}

/// The analysis of bob's query names the hidden table; nothing bob can read does: the rows, an error, the row of
/// `system.queries`, EXPLAIN, or the log.
#[test]
fn a_table_behind_a_definer_view_is_not_shown_to_the_caller() {
    let history = tempfile::tempdir().unwrap();
    let w = World::new(history.path());
    let bob = w.session("bob", false);
    assert_eq!(
        reads(&bob, "SELECT * FROM dv"),
        ["hidden_base < dv (definer)"]
    );

    let rows = |sql: &str| {
        let batches = block_on(async { bob.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(batches.iter().any(|b| b.num_rows() > 0), "{sql}: no rows");
        format!("{batches:?}")
    };
    let mut seen = Vec::new();
    let log = logged(|| {
        seen.push(rows("SELECT * FROM dv"));
        for sql in [
            "SELECT nope FROM dv",
            "SELECT raise_error('stop') FROM dv",
            "EXPLAIN SELECT * FROM dv",
            "EXPLAIN EXTENDED SELECT * FROM dv",
        ] {
            match block_on(async { bob.sql(sql).await?.collect().await }) {
                Ok(batches) => seen.push(format!("{batches:?}")),
                Err(e) => seen.push(format!("{e} {e:?}")),
            }
        }
    });
    w.rt.profile_history.as_ref().unwrap().flush();
    seen.push(rows(
        "SELECT * FROM system.queries WHERE contains(query_text, 'FROM dv')",
    ));
    seen.push(log);
    for text in seen {
        assert!(!text.contains("hidden_base"), "{text}");
    }
}
