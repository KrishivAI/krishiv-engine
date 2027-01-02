// SPDX-License-Identifier: Apache-2.0
//! `Session::check_statement` (ADR 0077): a complete answer lists what a run asks the policy about, every
//! other answer says why it is not complete, and a check changes nothing.
#![cfg(test)]
use crate::analyze::DIRECTORY_CASES;
use crate::analyze::analyze_support::{corpus, corpus_session};
use crate::literal_path::sql_path;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::lineage::schema::{securable_kind, securable_name};
use krishiv_session::{
    AccessDecision, AccessPolicy, BoxFuture, CheckRefused, DenyAll, PolicyVersion, Principal,
    PrincipalKind, Privilege, Securable, Session, StatementCheck, StatementCheckAnswer,
};

/// Allows everything and keeps every question, those asked while a statement executes too.
#[derive(Default)]
struct Asked(Mutex<Vec<(String, Securable)>>);

impl Asked {
    fn take(&self) -> Vec<(String, Securable)> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

impl AccessPolicy for Asked {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        self.0
            .lock()
            .unwrap()
            .push((privilege.to_string(), securable.clone()));
        Box::pin(std::future::ready(Ok(AccessDecision::Allow)))
    }
}

fn service() -> Principal {
    Principal::new("statements", PrincipalKind::Service)
}

fn request(sql: &str) -> StatementCheck {
    StatementCheck {
        sql: sql.to_owned(),
        catalog: "spark_catalog".to_owned(),
        namespace: "default".to_owned(),
        profile: None,
        settings: BTreeMap::new(),
    }
}

fn check(s: &Session, sql: &str) -> Result<StatementCheckAnswer, CheckRefused> {
    block_on(s.check_statement(service(), request(sql), ()))
}

fn codes(a: &StatementCheckAnswer) -> Vec<&'static str> {
    a.incomplete.iter().map(|r| r.code()).collect()
}

/// One line per object: `SELECT table spark_catalog.default.t via spark_catalog.default.v`.
fn lines(a: &StatementCheckAnswer) -> Vec<String> {
    a.objects
        .iter()
        .map(|o| {
            let via: Vec<String> = o.via.iter().map(|v| v.join(".")).collect();
            let mut line = format!("{} {} {}", o.privilege, o.kind, o.name.join("."));
            if !via.is_empty() {
                write!(line, " via {}", via.join(" > ")).unwrap();
            }
            if o.definer {
                line.push_str(" (definer)");
            }
            line
        })
        .collect()
}

fn session(policy: Arc<dyn AccessPolicy>) -> Session {
    Session::builder()
        .principal(Principal::new("ann", PrincipalKind::User))
        .access_policy(policy)
        .build()
        .unwrap()
}

/// A question or object with folded case, as `(privilege, text)`.
/// `securable` as [`listed`] writes an object: its kind, then its name parts joined by dots.
fn unquoted(securable: &Securable) -> String {
    let name = securable_name(securable).join(".");
    format!("{} {name}", securable_kind(securable))
}

fn folded(privilege: &str, kind_and_name: &str) -> (String, String) {
    (privilege.to_owned(), kind_and_name.to_lowercase())
}

/// Every write check asks `SELECT` first, to refuse a filtered reader; a denial of it lets the
/// write go on, so it is no requirement and the answer lists only the write.
fn write_probe(asked: &(String, String), listed: &BTreeSet<(String, String)>) -> bool {
    asked.0 == "SELECT"
        && ["CREATE", "DROP", "MODIFY"]
            .iter()
            .any(|write| listed.contains(&((*write).to_owned(), asked.1.clone())))
}

/// A listing asks `BROWSE` on each entry and leaves out the refused ones, so only the listed
/// namespace or catalog is a requirement.
fn row_filter(asked: &(String, String), listed: &BTreeSet<(String, String)>) -> bool {
    let parent = asked
        .1
        .split_once(' ')
        .filter(|(kind, _)| matches!(*kind, "table" | "view" | "namespace"))
        .and_then(|(_, name)| name.rsplit_once('.'))
        .map(|(parent, _)| format!("namespace {parent}"));
    asked.0 == "BROWSE"
        && parent.is_some_and(|p| {
            ["BROWSE", "SELECT"]
                .iter()
                .any(|held| listed.contains(&((*held).to_owned(), p.clone())))
        })
}

fn listed(a: &StatementCheckAnswer) -> BTreeSet<(String, String)> {
    a.objects
        .iter()
        .map(|o| folded(&o.privilege, &format!("{} {}", o.kind, o.name.join("."))))
        .collect()
}

/// Test 1 of the design: over the parser corpus (at least one statement of every kind; its own test keeps that
/// true) and the DDL cases, a run asks nothing that a complete answer does not list, except the directories the
/// contract of `complete` leaves out. The incomplete answers are pinned with their codes.
#[test]
#[cfg_attr(
    windows,
    ignore = "the corpus uses Unix absolute paths (`/tmp/o`), which have no drive on Windows"
)]
fn a_run_asks_nothing_a_complete_answer_does_not_list() {
    let dir = tempfile::tempdir().unwrap();
    let dir = sql_path(dir.path());
    let extra = DIRECTORY_CASES
        .iter()
        .map(|(label, setup, sql)| ((*label).to_owned(), *setup, sql.replace("{dir}", &dir)));
    let cases = corpus()
        .into_iter()
        .map(|(label, sql)| (label, &[][..], sql))
        .chain(extra);
    let (mut compared, mut missing, mut incomplete) = (0, String::new(), String::new());
    for (label, setup, sql) in cases {
        let policy = Arc::new(Asked::default());
        let s = session(Arc::<Asked>::clone(&policy));
        corpus_session(&s);
        for sql in setup {
            block_on(s.sql(sql)).unwrap();
        }
        policy.take();
        let answer = check(&s, &sql);
        assert!(
            policy.take().is_empty(),
            "{label}: {sql}: the check asked the policy of the session it starts from"
        );
        let a = match answer {
            Ok(a) => a,
            // The check does not see the session's temporary views, so some statements name nothing.
            Err(CheckRefused::Statement(_)) => continue,
            Err(CheckRefused::Request(e)) => panic!("{label}: {sql}: {e}"),
        };
        if !a.complete() {
            writeln!(
                incomplete,
                "{label}: {}: {}",
                sql.replace(&dir, "{dir}"),
                codes(&a).join(", ")
            )
            .unwrap();
            continue;
        }
        if block_on(s.sql(&sql)).is_err() {
            continue;
        }
        compared += 1;
        let listed = listed(&a);
        for (privilege, securable) in policy.take() {
            // `system.*` tables filter their rows by `MONITOR`; that is not a requirement of the statement.
            if privilege == "MONITOR" {
                continue;
            }
            let text = match &securable {
                Securable::Path(p) => {
                    let p = p.to_string().to_lowercase();
                    // The storage directory of a listed object, or a second privilege on a listed path.
                    if p.contains("krishiv-warehouse-")
                        || listed.iter().any(|(_, o)| *o == format!("path {p}"))
                    {
                        continue;
                    }
                    format!("path {p}")
                }
                other => unquoted(other),
            };
            let asked = folded(&privilege, &text);
            if !listed.contains(&asked)
                && !write_probe(&asked, &listed)
                && !row_filter(&asked, &listed)
            {
                writeln!(missing, "{label}: {sql}: {asked:?} is not in {listed:?}").unwrap();
            }
        }
    }
    assert!(missing.is_empty(), "\n{missing}");
    assert!(compared >= 50, "{compared} compared");
    insta::assert_snapshot!(incomplete);
}

/// The cases whose run asks more than their targets say (design section 5): each says so.
#[test]
#[cfg_attr(windows, ignore = "the paths have no drive")]
fn what_a_check_cannot_list_has_its_code() {
    let s = session(Arc::new(Asked::default()));
    for sql in [
        "CREATE TABLE t (a INT, k INT) USING parquet PARTITIONED BY (k)",
        "CREATE VIEW v AS SELECT a FROM t",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    for (sql, code) in [
        (
            "CREATE TEMPORARY VIEW x USING parquet OPTIONS (path '/tmp/x')",
            "PATH_READ",
        ),
        ("SELECT * FROM parquet.`/tmp/x`", "PATH_READ"),
        ("REFRESH '/tmp/x'", "PATH_READ"),
        (
            "CREATE TABLE x (a INT) USING parquet OPTIONS (path '/tmp/x')",
            "OTHER",
        ),
        (
            "CREATE TABLE x (a INT) USING parquet OPTIONS ('fs.s3a.endpoint' 'h')",
            "OTHER",
        ),
        (
            "INSERT OVERWRITE DIRECTORY '/tmp/x' USING parquet OPTIONS ('fs.s3a.endpoint' 'h') SELECT 1",
            "OTHER",
        ),
        (
            "INSERT OVERWRITE DIRECTORY '/tmp/x' USING parquet OPTIONS ('k' secret('s', 'k')) SELECT 1",
            "OTHER",
        ),
        ("SET fs.s3a.endpoint = h", "OTHER"),
        ("RESET fs.s3a.endpoint", "OTHER"),
        ("ALTER TABLE t SET SERDEPROPERTIES ('k' = 'v')", "OTHER"),
        ("ALTER TABLE t ADD PARTITION (k = 1)", "FILES_NOT_LISTED"),
        ("ALTER TABLE t DROP PARTITION (k = 1)", "FILES_NOT_LISTED"),
        (
            "ALTER TABLE t PARTITION (k = 1) RENAME TO PARTITION (k = 2)",
            "FILES_NOT_LISTED",
        ),
        (
            "ALTER TABLE t PARTITION (k = 1) SET LOCATION '/tmp/x'",
            "FILES_NOT_LISTED",
        ),
        ("ALTER TABLE t RECOVER PARTITIONS", "FILES_NOT_LISTED"),
        ("MSCK REPAIR TABLE t", "FILES_NOT_LISTED"),
        ("SHOW CREATE TABLE t", "OTHER"),
        ("SHOW CREATE TABLE v", "OTHER"),
        ("DROP NAMESPACE default CASCADE", "OTHER"),
        ("EXECUTE IMMEDIATE 'SELECT ?' USING 1", "DYNAMIC_SQL"),
        ("BEGIN SELECT 1; END", "SCRIPT"),
        ("DECLARE x INT", "SCRIPT"),
        ("GRANT SELECT ON TABLE t TO USER:bob", "OTHER"),
        (
            "MERGE INTO t USING v ON t.a = v.a WHEN MATCHED AND EXISTS (SELECT 1 FROM v) THEN DELETE",
            "SUBQUERY_IN_WRITE",
        ),
        (
            "INSERT INTO t REPLACE WHERE a IN (SELECT a FROM v) SELECT 1, 2",
            "SUBQUERY_IN_WRITE",
        ),
    ] {
        let a = check(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert!(!a.complete(), "{sql}");
        assert_eq!(codes(&a), [code], "{sql}");
    }
}

/// Under a store setting of its own, a run asks for `MANAGE` on the cluster before any write.
#[test]
fn a_changed_store_setting_is_refused() {
    let s = session(Arc::new(Asked::default()));
    block_on(s.sql("CREATE TABLE t (a INT)")).unwrap();
    let mut r = request("INSERT INTO t VALUES (1)");
    r.settings
        .insert("fs.s3a.endpoint".to_owned(), "h".to_owned());
    let e = block_on(s.check_statement(service(), r, ())).unwrap_err();
    assert!(matches!(e, CheckRefused::Request(_)), "{e:?}");
}

/// Tables behind views name the views they are read through; a definer view hides what it reads.
#[test]
fn views_name_what_they_are_read_through() {
    let s = session(Arc::new(Asked::default()));
    for sql in [
        "CREATE TABLE t (a INT)",
        "CREATE VIEW v AS SELECT a FROM t",
        "CREATE VIEW w AS SELECT a FROM v",
        "CREATE VIEW d SQL SECURITY DEFINER AS SELECT a FROM t",
        "CREATE VIEW over_d AS SELECT a FROM d",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    let a = check(&s, "SELECT * FROM w").unwrap();
    assert!(a.complete());
    assert_eq!(
        lines(&a),
        [
            "SELECT table spark_catalog.default.t via spark_catalog.default.w > spark_catalog.default.v",
            "SELECT view spark_catalog.default.v via spark_catalog.default.w",
            "SELECT view spark_catalog.default.w",
        ]
    );
    // Read both ways: each way is an entry.
    let a = check(&s, "SELECT * FROM t UNION ALL SELECT * FROM v").unwrap();
    assert!(a.complete());
    assert_eq!(
        lines(&a),
        [
            "SELECT table spark_catalog.default.t",
            "SELECT table spark_catalog.default.t via spark_catalog.default.v",
            "SELECT view spark_catalog.default.v",
        ]
    );
    for sql in ["SELECT * FROM d", "SELECT * FROM over_d"] {
        let a = check(&s, sql).unwrap();
        assert_eq!(codes(&a), ["VIEW_NOT_EXPANDED"], "{sql}");
        assert!(
            a.objects.iter().any(|o| o.definer && o.name[2] == "d"),
            "{sql}: {:?}",
            lines(&a)
        );
    }
}

/// Definer and caller's-rights views in one chain: what is under the definer view is not listed, the answer
/// says so, and a table that is also read directly is listed as the direct read it is.
#[test]
fn a_chain_of_mixed_views_hides_only_what_its_definer_view_reads() {
    let s = session(Arc::new(Asked::default()));
    for sql in [
        "CREATE TABLE t (a INT)",
        "CREATE TABLE u (a INT)",
        "CREATE VIEW inner_v AS SELECT a FROM t",
        "CREATE VIEW d SQL SECURITY DEFINER AS SELECT a FROM inner_v",
        "CREATE VIEW outer_v AS SELECT a FROM d UNION ALL SELECT a FROM u",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    let a = check(&s, "SELECT * FROM outer_v").unwrap();
    assert_eq!(codes(&a), ["VIEW_NOT_EXPANDED"]);
    assert_eq!(
        lines(&a),
        [
            "SELECT table spark_catalog.default.u via spark_catalog.default.outer_v",
            "SELECT view spark_catalog.default.d via spark_catalog.default.outer_v (definer)",
            "SELECT view spark_catalog.default.outer_v",
        ]
    );
    let a = check(&s, "SELECT * FROM t UNION ALL SELECT * FROM outer_v").unwrap();
    assert_eq!(codes(&a), ["VIEW_NOT_EXPANDED"]);
    let t: Vec<String> = lines(&a).into_iter().filter(|l| l.contains(".t")).collect();
    assert_eq!(t, ["SELECT table spark_catalog.default.t"]);
}

/// Tests 4 and 6 of the design: a check leaves no result and no query behind, neither its text nor its row,
/// and a run after it is asked about as if there had been none.
#[test]
fn a_check_leaves_no_query_and_no_result() {
    let asked = Arc::new(Asked::default());
    let s = session(Arc::<Asked>::clone(&asked));
    s.conf().set("krishiv.resultCache.enabled", "true").unwrap();
    block_on(s.sql("CREATE TABLE t (a STRING)")).unwrap();
    let sql = "SELECT * FROM t WHERE a = 'hunter2'";
    assert!(check(&s, sql).unwrap().complete());
    asked.take();
    let rows = |sql: &str| -> usize {
        block_on(block_on(s.sql(sql)).unwrap().collect())
            .unwrap()
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum()
    };
    // In two pieces, so that this query does not find itself.
    let known = "SELECT * FROM system.queries \
                 WHERE lower(CAST(struct(*) AS STRING)) LIKE '%whe' || 're a = %'";
    assert_eq!(rows(known), 0, "the check is no query");
    asked.take();
    assert_eq!(rows(sql), 0);
    let after_run = asked.take();
    assert_eq!(rows(known), 1, "the run is one");
    assert!(
        after_run
            .iter()
            .any(|(privilege, on)| privilege == "SELECT" && unquoted(on).contains("default.t")),
        "the run asks the policy itself"
    );
}

/// Test 3 of the design: the check has a policy of its own at every step, so a caller without any grant
/// gets the list, and a run by that caller is refused all the same.
#[test]
fn the_answer_does_not_depend_on_grants_and_gives_none() {
    let open = session(Arc::new(Asked::default()));
    let closed = Session::builder()
        .runtime(Arc::clone(open.runtime()))
        .principal(service())
        .access_policy(Arc::new(DenyAll))
        .build()
        .unwrap();
    for sql in [
        "CREATE TABLE t (a INT)",
        "CREATE TABLE u (a INT)",
        "CREATE VIEW v AS SELECT a FROM t",
    ] {
        block_on(open.sql(sql)).unwrap();
    }
    for sql in [
        "SELECT * FROM v",
        "FROM t INSERT INTO t SELECT a INSERT INTO u SELECT a",
        "EXECUTE IMMEDIATE 'SELECT * FROM v'",
        "INSERT INTO u SELECT a FROM v",
    ] {
        let a = check(&closed, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert!(a.complete(), "{sql}: {:?}", codes(&a));
        assert_eq!(lines(&a), lines(&check(&open, sql).unwrap()), "{sql}");
        let e = block_on(closed.sql(sql)).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{sql}"
        );
    }
}

/// Test 2 of the design, on the session catalog: nothing a check looks at is changed, in the catalog or in the
/// session it starts from.
#[test]
fn a_check_changes_nothing() {
    let s = session(Arc::new(Asked::default()));
    block_on(s.sql("CREATE TABLE t (a INT)")).unwrap();
    block_on(s.sql("INSERT INTO t VALUES (1)")).unwrap();
    let rows = |sql: &str| -> usize {
        block_on(block_on(s.sql(sql)).unwrap().collect())
            .unwrap()
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum()
    };
    let live = "SELECT * FROM system.sessions WHERE state = 'active'";
    let sessions = rows(live);
    for sql in [
        "INSERT INTO t VALUES (2)",
        "TRUNCATE TABLE t",
        "DROP TABLE t",
        "CREATE TABLE made (a INT)",
        "CREATE TABLE made AS SELECT * FROM t",
        "CREATE DATABASE made",
        "CREATE TEMPORARY VIEW made AS SELECT 1",
        "SET spark.sql.shuffle.partitions = 7",
        "USE SCHEMA default",
        "CACHE TABLE t",
    ] {
        check(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    assert_eq!(rows("SELECT * FROM t"), 1);
    assert_eq!(rows("SHOW TABLES"), 1);
    assert_eq!(rows("SHOW DATABASES LIKE 'made'"), 0);
    assert_ne!(
        s.conf().get("spark.sql.shuffle.partitions").as_deref(),
        Some("7")
    );
    assert_eq!(rows(live), sessions, "no session is left");
}

/// The answer names what the caller must compare before the run.
#[test]
fn the_answer_repeats_its_context() {
    let s = session(Arc::new(Asked::default()));
    let mut r = request("SELECT ${x}");
    r.settings.insert("x".to_owned(), "1 AS one".to_owned());
    let a = block_on(s.check_statement(service(), r, ())).unwrap();
    assert_eq!(a.sha256.len(), 64);
    assert_eq!(a.settings["x"], "1 AS one");
    assert_eq!(
        (a.catalog.as_str(), a.namespace.as_str()),
        ("spark_catalog", "default")
    );
    assert!(a.complete());
    assert!(a.objects.is_empty());
}

#[test]
fn a_request_without_its_context_is_refused() {
    let s = session(Arc::new(Asked::default()));
    for edit in [
        (|r: &mut StatementCheck| r.sql = " ".to_owned()) as fn(&mut StatementCheck),
        |r| r.catalog = String::new(),
        |r| r.namespace = " ".to_owned(),
        |r| r.sql = "x".repeat((1 << 20) + 1),
    ] {
        let mut r = request("SELECT 1");
        edit(&mut r);
        let e = block_on(s.check_statement(service(), r, ())).unwrap_err();
        assert!(matches!(e, CheckRefused::Request(_)), "{e:?}");
    }
    // What a run refuses, the check refuses with the run's error.
    for sql in ["SELEC 1", "SELECT * FROM not_there"] {
        let Err(CheckRefused::Statement(e)) = check(&s, sql) else {
            panic!("{sql}");
        };
        let run = block_on(s.sql(sql)).unwrap_err();
        assert_eq!(e.error_class(), run.error_class(), "{sql}");
    }
}

/// `CACHE TABLE` and a `MERGE` source give a name without a query; a run reads it as a query, so a view there is
/// read through to its tables.
#[test]
fn a_relation_read_by_name_alone_is_read_through() {
    let policy = Arc::new(Asked::default());
    let s = session(Arc::<Asked>::clone(&policy));
    for sql in [
        "CREATE TABLE t (a INT)",
        "CREATE TABLE m (a INT)",
        "CREATE VIEW v AS SELECT a FROM t",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    let through = "SELECT table spark_catalog.default.t via spark_catalog.default.v".to_owned();
    for sql in [
        "CACHE TABLE v",
        "CACHE LAZY TABLE v",
        "MERGE INTO m USING v ON m.a = v.a WHEN MATCHED THEN DELETE",
    ] {
        let a = check(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert!(a.complete(), "{sql}: {:?}", codes(&a));
        assert!(lines(&a).contains(&through), "{sql}: {:?}", lines(&a));
    }
    // A run of it asks for nothing else.
    policy.take();
    let listed = listed(&check(&s, "CACHE TABLE v").unwrap());
    block_on(s.sql("CACHE TABLE v")).unwrap();
    for (privilege, securable) in policy.take() {
        if !matches!(securable, Securable::Path(_)) {
            let asked = folded(&privilege, &unquoted(&securable));
            assert!(listed.contains(&asked), "{asked:?} is not in {listed:?}");
        }
    }
    assert!(matches!(
        check(&s, "CACHE TABLE missing"),
        Err(CheckRefused::Statement(_))
    ));
}

/// A literal `IDENTIFIER(..)` is the name it holds, as when the statement runs. One to compute is not
/// evaluated: what stands there is not known, and the answer says so.
#[test]
fn a_name_in_an_identifier_clause_is_read_as_its_run_reads_it() {
    let s = session(Arc::new(Asked::default()));
    for sql in [
        "CREATE TABLE t (a INT, b INT)",
        "CREATE TABLE m (a INT, b INT)",
        "CREATE VIEW v AS SELECT a, b FROM t",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    let through = "SELECT table spark_catalog.default.t via spark_catalog.default.v".to_owned();
    for sql in [
        "SELECT * FROM IDENTIFIER('v')",
        "INSERT INTO IDENTIFIER('m') SELECT * FROM IDENTIFIER('default.v')",
        "MERGE INTO m USING IDENTIFIER('v') AS s ON m.a = s.a WHEN MATCHED THEN DELETE",
        "EXECUTE IMMEDIATE \"MERGE INTO m USING IDENTIFIER('v') AS s ON m.a = s.a WHEN MATCHED THEN DELETE\"",
    ] {
        let a = check(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert!(a.complete(), "{sql}: {:?}", codes(&a));
        assert!(lines(&a).contains(&through), "{sql}: {:?}", lines(&a));
    }
    for sql in [
        "SELECT * FROM IDENTIFIER('v' || '')",
        "INSERT INTO IDENTIFIER('m' || '') SELECT 1, 2",
        "MERGE INTO m USING IDENTIFIER('v' || '') AS s ON m.a = s.a WHEN MATCHED THEN DELETE",
        "MERGE INTO m USING (SELECT * FROM IDENTIFIER(lower('V'))) AS s ON m.a = s.a WHEN MATCHED THEN DELETE",
        "EXECUTE IMMEDIATE \"SELECT * FROM IDENTIFIER('v' || '')\"",
    ] {
        let a = check(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(codes(&a), ["DYNAMIC_SQL"], "{sql}");
    }
}

/// The run of a `MERGE` replaces the variables of its source and of its target's name once more: where that gives
/// another text, what it reads is known only when the statement runs.
#[test]
fn a_merge_with_a_variable_left_in_it_is_incomplete() {
    let s = session(Arc::new(Asked::default()));
    for sql in ["CREATE TABLE t (a INT)", "CREATE TABLE m (a INT)"] {
        block_on(s.sql(sql)).unwrap();
    }
    let merge_into = |target: &str, source: &str| {
        let mut r = request(&format!(
            "MERGE INTO {target} AS m USING {source} AS s ON m.a = s.a WHEN MATCHED THEN DELETE"
        ));
        for (k, v) in [("a", "$"), ("b", "t")] {
            r.settings.insert(k.to_owned(), v.to_owned());
        }
        block_on(s.check_statement(service(), r, ())).unwrap()
    };
    let merge = |source: &str| merge_into("m", source);
    let a = merge_into("`${a}{b}`", "t");
    assert_eq!(codes(&a), ["DYNAMIC_SQL"], "{a:?}");
    let a = merge_into("${b}", "t");
    assert!(a.complete(), "{a:?}");
    let a = merge("(SELECT a FROM `${a}{b}`)");
    assert_eq!(codes(&a), ["DYNAMIC_SQL"], "{a:?}");
    let a = merge("(SELECT a FROM ${b})");
    assert!(a.complete(), "{a:?}");
    let a = merge("`${a}{b}`");
    assert!(a.complete(), "{a:?}");
    let t = "SELECT table spark_catalog.default.t".to_owned();
    assert!(lines(&a).contains(&t), "{:?}", lines(&a));
}

/// A run reads the process environment where its session may; the check reads none and says that the text is
/// another one, without the value.
#[test]
fn a_variable_of_the_environment_that_a_run_reads_is_incomplete() {
    use krishiv_session::EngineRuntime;
    use krishiv_session::catalog_decl::DeclMode;
    use krishiv_session::catalog_registry::CatalogSetup;
    let made = |s: Session| {
        for sql in ["CREATE TABLE t (a INT)", "CREATE TABLE m (a INT)"] {
            block_on(s.sql(sql)).unwrap();
        }
        s
    };
    let served = |on: &str| {
        let rt = EngineRuntime::builder()
            .catalogs(CatalogSetup::new(DeclMode::Server))
            .config("krishiv.server.sql.substituteEnvironment", on)
            .build()
            .unwrap();
        let base = Session::builder().runtime(rt).build().unwrap();
        made(base.new_session_as(service(), Arc::new(Asked::default())))
    };
    let asked = |s: &Session, sql: &str, substitute: &str| {
        let mut r = request(sql);
        for (k, v) in [("a", "$"), ("spark.sql.variable.substitute", substitute)] {
            r.settings.insert(k.to_owned(), v.to_owned());
        }
        block_on(s.check_statement(service(), r, ())).unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    };
    let value = std::env::var("PATH").unwrap();
    let (on, off) = (served("true"), served("false"));
    for s in [&on, &made(session(Arc::new(Asked::default())))] {
        for sql in [
            "SELECT '${env:PATH}'",
            "SELECT '${system:PATH}' FROM t",
            // It does not parse until the value is in it.
            "SELECT * FROM ${env:PATH}",
            // No table has the name as written.
            "SELECT * FROM `${env:PATH}`",
            "WITH `${a}{env:PATH}` AS (SELECT 1) SELECT * FROM IDENTIFIER('`${env:PATH}`')",
            "MERGE INTO m USING (SELECT a FROM `${a}{env:PATH}`) AS s ON m.a = s.a WHEN MATCHED THEN DELETE",
            "EXECUTE IMMEDIATE 'SELECT \"${env:PATH}\"'",
        ] {
            let a = asked(s, sql, "true");
            assert_eq!(codes(&a), ["DYNAMIC_SQL"], "{sql}");
            assert!(!format!("{a:?}").contains(&value), "{sql}");
        }
        let a = asked(s, "SELECT '${env:PATH}' FROM t", "false");
        assert!(a.complete(), "{:?}", codes(&a));
    }
    // A run of this session leaves the reference as written too.
    let a = asked(&off, "SELECT '${env:PATH}' FROM t", "true");
    assert!(a.complete(), "{:?}", codes(&a));
    // So does a run where a secret scope holds the variable, for that variable only.
    let rt = EngineRuntime::builder()
        .config("krishiv.secrets.path.provider", "env")
        .config("krishiv.secrets.path.prefix", "PATH")
        .build()
        .unwrap();
    let scoped = made(Session::builder().runtime(rt).build().unwrap());
    for reference in ["${env:PATH}", "${system:PATH}"] {
        let a = asked(&scoped, &format!("SELECT '{reference}' FROM t"), "true");
        assert!(a.complete(), "{reference}: {:?}", codes(&a));
    }
    let a = asked(&scoped, "SELECT '${env:HOME}' FROM t", "true");
    assert_eq!(codes(&a), ["DYNAMIC_SQL"]);
}

/// A statement that changes a Delta table named by its path asks for the path when it runs, whatever it reads.
#[cfg(feature = "delta")]
#[test]
#[cfg_attr(windows, ignore = "the paths have no drive")]
fn a_change_of_a_delta_table_by_path_is_incomplete() {
    let dir = tempfile::tempdir().unwrap();
    let at = sql_path(&dir.path().join("d"));
    let new = sql_path(&dir.path().join("new"));
    let policy = Arc::new(Asked::default());
    let s = session(Arc::<Asked>::clone(&policy));
    for sql in [
        format!("CREATE TABLE d (a INT) USING delta LOCATION '{at}'"),
        "INSERT INTO d VALUES (1)".to_owned(),
        "CREATE TABLE src (a INT)".to_owned(),
    ] {
        block_on(s.sql(&sql)).unwrap();
    }
    for sql in [
        format!(
            "MERGE INTO delta.`{at}` AS m USING IDENTIFIER('src') AS s ON m.a = s.a WHEN MATCHED THEN DELETE"
        ),
        format!(
            "MERGE INTO delta.`{at}` AS m USING src AS s ON m.a = s.a WHEN MATCHED THEN DELETE"
        ),
        format!(
            "MERGE INTO DELTA.`{at}` AS m USING (SELECT a FROM src) AS s ON m.a = s.a WHEN MATCHED THEN DELETE"
        ),
        format!("UPDATE delta.`{at}` SET a = 2"),
        format!("DELETE FROM delta.`{at}` WHERE a = 7"),
        format!("INSERT INTO delta.`{at}` SELECT a FROM src"),
        format!("CREATE TABLE delta.`{new}` (a INT) USING delta"),
    ] {
        policy.take();
        let a = check(&s, &sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(codes(&a), ["PATH_READ"], "{sql}");
        assert!(policy.take().is_empty(), "{sql}");
        block_on(async { s.sql(&sql).await?.collect().await }).unwrap();
        let path = |(_, o): &(String, Securable)| matches!(o, Securable::Path(_));
        assert!(policy.take().iter().any(path), "{sql}");
    }
    for sql in [
        "MERGE INTO d USING src AS s ON d.a = s.a WHEN MATCHED THEN DELETE",
        "CREATE TABLE plain (a INT)",
        "CREATE TABLE plain (a INT) USING delta",
    ] {
        let a = check(&s, sql).unwrap();
        assert!(a.complete(), "{sql}: {:?}", codes(&a));
    }
}

/// As for Delta: a statement that changes a Hudi table named by its path asks for the path when it runs.
#[cfg(feature = "hudi")]
#[test]
#[cfg_attr(windows, ignore = "the paths have no drive")]
fn a_change_of_a_hudi_table_by_path_is_incomplete() {
    let dir = tempfile::tempdir().unwrap();
    let at = sql_path(&dir.path().join("h"));
    let policy = Arc::new(Asked::default());
    let s = session(Arc::<Asked>::clone(&policy));
    for sql in [
        format!(
            "CREATE TABLE h (a INT, b INT) USING hudi TBLPROPERTIES (primaryKey = 'a') LOCATION '{at}'"
        ),
        "INSERT INTO h VALUES (1, 1)".to_owned(),
        "CREATE TABLE src (a INT, b INT)".to_owned(),
    ] {
        block_on(async { s.sql(&sql).await?.collect().await }).unwrap();
    }
    for sql in [
        format!(
            "MERGE INTO hudi.`{at}` AS m USING src AS s ON m.a = s.a WHEN MATCHED THEN UPDATE SET b = s.b"
        ),
        format!("UPDATE HUDI.`{at}` SET b = 2"),
        format!("DELETE FROM hudi.`{at}` WHERE a = 7"),
        format!("INSERT INTO hudi.`{at}` SELECT a, b FROM src"),
    ] {
        policy.take();
        let a = check(&s, &sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(codes(&a), ["PATH_READ"], "{sql}");
        assert!(policy.take().is_empty(), "{sql}");
        block_on(async { s.sql(&sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let path = |(_, o): &(String, Securable)| matches!(o, Securable::Path(_));
        assert!(policy.take().iter().any(path), "{sql}");
    }
}

/// Design section 1: the check sees no object of the session it starts from, so a temporary view is not found, and
/// one that shadows a table does not hide the table.
#[test]
fn a_check_sees_no_temporary_view() {
    let s = session(Arc::new(Asked::default()));
    for sql in [
        "CREATE TABLE t (a INT)",
        "CREATE TABLE u (a INT)",
        "CREATE TEMPORARY VIEW only_here AS SELECT a FROM t",
        "CREATE TEMPORARY VIEW u AS SELECT a FROM t",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    match check(&s, "SELECT * FROM only_here") {
        Err(CheckRefused::Statement(e)) => {
            assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
        }
        other => panic!("{other:?}"),
    }
    let names = |sql: &str| -> Vec<String> {
        let a = check(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert!(a.complete(), "{sql}: {:?}", codes(&a));
        a.objects
            .iter()
            .filter(|o| o.kind == "table")
            .map(|o| o.name.last().unwrap().clone())
            .collect()
    };
    assert_eq!(names("SELECT * FROM u"), ["u"]);
    assert_eq!(names("CREATE TEMPORARY VIEW x AS SELECT a FROM t"), ["t"]);
}

/// Test 1's Delta case: a table made over an existing one reads its log, and a complete answer still lists what the
/// run asks.
#[cfg(feature = "delta")]
#[test]
#[cfg_attr(windows, ignore = "the paths have no drive")]
fn a_delta_table_over_an_existing_one_lists_what_its_run_asks() {
    let dir = tempfile::tempdir().unwrap();
    let at = sql_path(&dir.path().join("d"));
    let policy = Arc::new(Asked::default());
    let s = session(Arc::<Asked>::clone(&policy));
    for sql in [
        format!("CREATE TABLE d (a INT) USING delta LOCATION '{at}'"),
        "INSERT INTO d VALUES (1)".to_owned(),
    ] {
        block_on(s.sql(&sql)).unwrap();
    }
    policy.take();
    let sql = format!("CREATE TABLE again USING delta LOCATION '{at}'");
    let a = check(&s, &sql).unwrap();
    assert!(policy.take().is_empty());
    block_on(s.sql(&sql)).unwrap();
    let listed = listed(&a);
    for (privilege, securable) in policy.take() {
        let asked = match &securable {
            Securable::Path(p) => folded(&privilege, &format!("path {p}")),
            other => folded(&privilege, &unquoted(other)),
        };
        // The `CREATE` of a listed path goes with its `MODIFY` (design section 3).
        let path =
            matches!(&securable, Securable::Path(_)) && listed.iter().any(|(_, o)| *o == asked.1);
        assert!(
            !a.complete() || path || listed.contains(&asked) || write_probe(&asked, &listed),
            "{asked:?} is not in {listed:?}"
        );
    }
}
