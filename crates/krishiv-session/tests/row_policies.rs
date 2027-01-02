// SPDX-License-Identifier: Apache-2.0
//! E14 (design `0.3.3-E14-row-filters-masks.md`): row filters and column masks a policy answers
//! with `AllowWith` are applied to every read of the table, and a policy that cannot be applied
//! as written is a denial that shows none of its text.
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion, RowColumnPolicy};
use krishiv_session::{
    AccessDecision, AccessPolicy, IntersectionPolicy, Principal, PrincipalKind, Privilege,
    Securable, Session,
};

const DENIED: &str = "KRISHIV_INSUFFICIENT_PERMISSIONS";

/// Every privilege allowed; `Select` on a table through `filter` and `masks` (SQL text).
struct Filtered {
    filter: Option<&'static str>,
    masks: Vec<(&'static str, &'static str)>,
}

fn parsed(text: &str) -> Arc<krishiv_plan::Expr> {
    krishiv_sql::parse_and_lower_named_expression(
        text,
        &krishiv_sql::ParserOptions::default(),
        krishiv_plan::SourceId(0),
    )
    .unwrap()
}

impl AccessPolicy for Filtered {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if privilege == Privilege::Select && matches!(securable, Securable::Table(_))
        {
            AccessDecision::AllowWith(RowColumnPolicy {
                row_filter: self.filter.map(parsed),
                column_masks: self
                    .masks
                    .iter()
                    .map(|(c, m)| ((*c).to_owned(), parsed(m)))
                    .collect::<BTreeMap<_, _>>(),
            })
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// `.0` for the table `t`; every other securable is allowed.
struct OnlyT(Arc<Filtered>);

impl AccessPolicy for OnlyT {
    fn version(&self) -> PolicyVersion {
        self.0.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        match securable {
            Securable::Table(t) if t.name == "t" => self.0.check(principal, securable, privilege),
            _ => Box::pin(std::future::ready(Ok(AccessDecision::Allow))),
        }
    }
}

/// `.policy` once `.on` is set; every privilege allowed before. Its version follows `.on`, so
/// nothing analyzed before the switch is reused after it.
struct Later {
    on: AtomicBool,
    policy: Arc<Filtered>,
}

impl AccessPolicy for Later {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(u64::from(self.on.load(Ordering::SeqCst)) + 1)
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if self.on.load(Ordering::SeqCst) {
            self.policy.check(principal, securable, privilege)
        } else {
            Box::pin(std::future::ready(Ok(AccessDecision::Allow)))
        }
    }
}

fn policy(filter: Option<&'static str>, masks: &[(&'static str, &'static str)]) -> Arc<Filtered> {
    Arc::new(Filtered {
        filter,
        masks: masks.to_vec(),
    })
}

/// A session under `policy` with the table `t` (`a` 1, 2, 3; `b` 10, 20, 30).
fn session(policy: Arc<dyn AccessPolicy>) -> Session {
    session_with(policy, Session::builder())
}

/// [`session`] from `builder`.
fn session_with(
    policy: Arc<dyn AccessPolicy>,
    builder: krishiv_session::SessionBuilder,
) -> Session {
    let s = builder
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(policy)
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(Int32Array::from(vec![10, 20, 30])),
        ],
    )
    .unwrap();
    s.register_batches("t", schema, vec![batch]).unwrap();
    s
}

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// The first column of every row, as `i64`.
fn ints(batches: &[RecordBatch]) -> Vec<i64> {
    let mut out = Vec::new();
    for b in batches {
        let c = b.column(0);
        match c.data_type() {
            DataType::Int32 => out.extend(
                c.as_primitive::<Int32Type>()
                    .values()
                    .iter()
                    .map(|v| i64::from(*v)),
            ),
            DataType::Int64 => out.extend(c.as_primitive::<Int64Type>().values().iter().copied()),
            other => panic!("{other}"),
        }
    }
    out.sort_unstable();
    out
}

fn class(r: Result<Vec<RecordBatch>, KrishivError>) -> String {
    r.err()
        .map(|e| e.error_class().name().to_owned())
        .unwrap_or_default()
}

#[test]
fn a_row_filter_hides_rows_from_every_read() {
    let s = session(policy(Some("a > 1"), &[]));
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [2, 3]);
    assert_eq!(ints(&run(&s, "SELECT count(*) FROM t").unwrap()), [2]);
    assert_eq!(
        ints(&run(&s, "SELECT a FROM t WHERE a = 1").unwrap()),
        Vec::<i64>::new()
    );
    assert_eq!(
        ints(&run(&s, "SELECT a FROM t WHERE NOT (a > 1)").unwrap()),
        Vec::<i64>::new()
    );
    // Both sides of a self-join, a CTE and a subquery read through it.
    assert_eq!(
        ints(&run(&s, "SELECT count(*) FROM t x JOIN t y ON x.a = y.a").unwrap()),
        [2]
    );
    assert_eq!(
        ints(
            &run(
                &s,
                "WITH c AS (SELECT a FROM t) SELECT a FROM c UNION ALL SELECT a FROM c"
            )
            .unwrap()
        ),
        [2, 2, 3, 3]
    );
    assert_eq!(
        ints(
            &run(
                &s,
                "SELECT a FROM t WHERE a IN (SELECT a FROM t WHERE a < 3)"
            )
            .unwrap()
        ),
        [2]
    );
    // A temporary view over the table and a DataFrame read.
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT a FROM t").unwrap();
    assert_eq!(ints(&run(&s, "SELECT a FROM v").unwrap()), [2, 3]);
    let rows = block_on(s.table("t").collect()).unwrap();
    assert_eq!(ints(&rows), [2, 3]);
}

#[test]
fn a_column_mask_replaces_the_value_everywhere_it_is_read() {
    let s = session(policy(None, &[("b", "b * 0")]));
    assert_eq!(ints(&run(&s, "SELECT b FROM t").unwrap()), [0, 0, 0]);
    assert_eq!(ints(&run(&s, "SELECT sum(b) FROM t").unwrap()), [0]);
    // A predicate on the column sees the mask, not the value below it.
    assert_eq!(
        ints(&run(&s, "SELECT a FROM t WHERE b = 20").unwrap()),
        Vec::<i64>::new()
    );
    assert_eq!(
        ints(&run(&s, "SELECT a FROM t ORDER BY b DESC, a").unwrap()),
        [1, 2, 3]
    );
    // Unmasked columns are read as they are.
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [1, 2, 3]);
}

#[test]
fn a_filter_and_a_mask_together() {
    let s = session(policy(Some("b >= 20"), &[("a", "-a")]));
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [-3, -2]);
}

#[test]
fn an_empty_policy_reads_every_row() {
    let s = session(policy(None, &[]));
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [1, 2, 3]);
}

#[test]
fn a_policy_that_cannot_be_applied_is_a_denial_without_its_text() {
    for (filter, masks) in [
        // Not boolean.
        (Some("a + 7701"), vec![]),
        // A mask of another type.
        (None, vec![("b", "'canary7701'")]),
        // A column the table does not have.
        (None, vec![("c7701", "0")]),
        // A column outside the table.
        (Some("zz7701 > 1"), vec![]),
        // An aggregate, a window, a nondeterministic call, a subquery.
        (Some("count(*) > 7701"), vec![]),
        (None, vec![("b", "sum(b) OVER ()")]),
        (Some("rand() > 0.7701"), vec![]),
        (Some("a IN (SELECT 7701)"), vec![]),
        // A function no built-in answers, and one qualified elsewhere.
        (Some("nope7701(a)"), vec![]),
        (Some("spark_catalog.default.f7701(a)"), vec![]),
    ] {
        let s = session(Arc::new(Filtered { filter, masks }));
        let e = run(&s, "SELECT a FROM t").unwrap_err();
        assert_eq!(e.error_class().name(), DENIED, "{filter:?}");
        assert!(!e.to_string().contains("7701"), "{e}");
    }
}

#[test]
fn a_session_function_cannot_answer_a_name_the_policy_calls() {
    let s = session(policy(Some("abs(a) > 1"), &[]));
    // No session function takes the name of a built-in.
    assert_eq!(
        class(run(
            &s,
            "CREATE TEMPORARY FUNCTION abs(x INT) RETURNS INT RETURN 100",
        )),
        "ROUTINE_ALREADY_EXISTS"
    );
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [2, 3]);
}

/// `sql` is refused as the policy's failure, not for another reason.
fn assert_denied(s: &Session, sql: &str, what: &str) {
    assert_eq!(class(run(s, sql)), DENIED, "{what}: {sql}");
}

#[test]
fn a_session_variable_cannot_answer_a_name_the_policy_holds() {
    // `lim` is no column of `t`: the read is refused, whatever the reader declares.
    for name in ["lim", "session.lim", "system.session.lim"] {
        let filter: &'static str = Box::leak(format!("a > {name}").into_boxed_str());
        let mask: &'static str = Box::leak(name.to_owned().into_boxed_str());
        for p in [policy(Some(filter), &[]), policy(None, &[("b", mask)])] {
            let s = session(p);
            assert_denied(&s, "SELECT a FROM t", name);
            run(&s, "DECLARE VARIABLE lim INT DEFAULT 0").unwrap();
            assert_eq!(ints(&run(&s, "SELECT lim").unwrap()), [0]);
            assert_denied(&s, "SELECT a FROM t", name);
            assert_denied(&s, "SELECT lim, a FROM t", name);
        }
    }
    // A struct variable's field.
    let s = session(policy(Some("a > st.lim"), &[]));
    run(
        &s,
        "DECLARE VARIABLE st STRUCT<lim: INT> DEFAULT named_struct('lim', 0)",
    )
    .unwrap();
    assert_denied(&s, "SELECT a FROM t", "st.lim");
    let s = session(policy(None, &[("b", "st.lim")]));
    run(
        &s,
        "DECLARE VARIABLE st STRUCT<lim: INT> DEFAULT named_struct('lim', 0)",
    )
    .unwrap();
    assert_denied(&s, "SELECT a FROM t", "mask st.lim");
}

#[test]
fn a_policy_cannot_ask_for_a_session_value_the_reader_chose() {
    // `USE`, `SET PATH` and `SET TIME ZONE` set these, so the reader would pick the policy's
    // answer.
    for call in [
        "current_schema()",
        "current_database()",
        "current_catalog()",
        "current_path()",
        "current_timezone()",
        "CURRENT_TIMEZONE()",
        "system.builtin.current_schema()",
        "CURRENT_SCHEMA()",
        "current_schema",
        "current_database",
        "current_catalog",
        "current_path",
    ] {
        let filter: &'static str = Box::leak(format!("{call} <> '' OR a > 1").into_boxed_str());
        let mask: &'static str =
            Box::leak(format!("CASE WHEN {call} <> '' THEN b ELSE 0 END").into_boxed_str());
        for p in [policy(Some(filter), &[]), policy(None, &[("b", mask)])] {
            assert_denied(&session(p), "SELECT a FROM t", call);
        }
    }
    // The reader's own query still may.
    let s = session(policy(Some("a > 1"), &[]));
    assert_eq!(
        ints(&run(&s, "SELECT a FROM t WHERE current_schema() <> ''").unwrap()),
        [2, 3]
    );
    assert_eq!(
        ints(&run(&s, "SELECT a FROM t WHERE current_timezone() <> ''").unwrap()),
        [2, 3]
    );
}

/// A view's `DEFAULT COLLATION` types the literals of the view's own text, never those of the
/// policy of a table it reads: the reader picks the first, the policy's author the second.
#[test]
fn the_default_collation_of_a_view_does_not_reach_the_policy() {
    const REGION: &str = "CASE a WHEN 1 THEN 'EU' WHEN 2 THEN 'eu' ELSE 'US' END = 'eu'";
    // The policy, the column to read and its values.
    let cases: [(Arc<Filtered>, &str, &[i64]); 6] = [
        (policy(Some("'x' = 'X' OR a > 2"), &[]), "a", &[3]),
        (policy(Some(REGION), &[]), "a", &[2]),
        (
            policy(
                Some("CAST('x' AS STRING) = CAST('X' AS STRING) OR a > 2"),
                &[],
            ),
            "a",
            &[3],
        ),
        (
            policy(None, &[("b", "CASE WHEN 'x' = 'X' THEN b ELSE 0 END")]),
            "b",
            &[0, 0, 0],
        ),
        (
            policy(
                None,
                &[(
                    "b",
                    "CASE WHEN CASE a WHEN 1 THEN 'EU' WHEN 2 THEN 'eu' ELSE 'US' END = 'eu' \
                     THEN b ELSE 0 END",
                )],
            ),
            "b",
            &[0, 0, 20],
        ),
        (
            policy(
                Some("'x' = 'X' OR a > 1"),
                &[("b", "CASE WHEN 'x' = 'X' THEN b ELSE 0 END")],
            ),
            "b",
            &[0, 0],
        ),
    ];
    for (i, (policy, column, want)) in cases.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let warehouse = dir.path().join("wh");
        let later = Arc::new(Later {
            on: AtomicBool::new(false),
            policy,
        });
        let s = session_with(
            Arc::clone(&later) as Arc<dyn AccessPolicy>,
            Session::builder().config("spark.sql.warehouse.dir", warehouse.to_str().unwrap()),
        );
        // `eq` shows that the view's own literals do take its collation.
        for sql in [
            "CREATE TABLE u USING parquet AS SELECT a, b FROM t",
            "CREATE TEMPORARY VIEW tv DEFAULT COLLATION UTF8_LCASE AS \
             SELECT a, b, 'x' = 'X' AS eq FROM t",
            "CREATE VIEW iv DEFAULT COLLATION UTF8_LCASE AS SELECT a, b, 'x' = 'X' AS eq FROM u",
            "CREATE VIEW dv DEFAULT COLLATION UTF8_LCASE SQL SECURITY DEFINER AS \
             SELECT a, b, 'x' = 'X' AS eq FROM u",
            "CREATE VIEW nested AS SELECT a, b, eq FROM dv",
        ] {
            run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        later.on.store(true, Ordering::SeqCst);
        for (from, filter) in [
            ("t", ""),
            ("u", ""),
            ("tv", " WHERE eq"),
            ("iv", " WHERE eq"),
        ] {
            let sql = format!("SELECT {column} FROM {from}{filter}");
            assert_eq!(ints(&run(&s, &sql).unwrap()), want, "policy {i}: {sql}");
        }
        // The definer reads `u` through the policy too.
        for from in ["dv", "nested"] {
            let sql = format!("SELECT {column} FROM {from} WHERE eq");
            assert_denied(&s, &sql, "a definer view over a guarded table");
        }
        // One query that reads the table on both paths.
        let sql = format!("SELECT {column} FROM t UNION ALL SELECT {column} FROM tv WHERE eq");
        let mut twice = [want, want].concat();
        twice.sort_unstable();
        assert_eq!(ints(&run(&s, &sql).unwrap()), twice, "policy {i}: {sql}");
    }
}

#[test]
fn a_column_of_the_table_wins_over_a_session_variable_in_the_policy() {
    let s = session(policy(Some("b >= 20"), &[]));
    run(&s, "DECLARE VARIABLE b INT DEFAULT 1000").unwrap();
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [2, 3]);
}

#[test]
fn a_parameter_of_the_readers_function_cannot_answer_a_name_the_policy_holds() {
    for policy in [
        policy(Some("a > lim"), &[]),
        policy(None, &[("a", "lim")]),
        policy(Some("a > f.lim"), &[]),
        policy(Some("a > g.lim"), &[]),
        policy(None, &[("a", "f.lim")]),
        policy(None, &[("a", "g.lim")]),
    ] {
        // The functions exist before the policy: creating one reads the table too.
        let later = Arc::new(Later {
            on: AtomicBool::new(false),
            policy,
        });
        let s = session(Arc::clone(&later) as _);
        for create in [
            "CREATE TEMPORARY FUNCTION f(lim INT) RETURNS BIGINT RETURN (SELECT sum(a) FROM t)",
            "CREATE TEMPORARY FUNCTION g(lim INT) RETURNS TABLE (a INT) RETURN SELECT a FROM t",
        ] {
            run(&s, create).unwrap();
        }
        later.on.store(true, Ordering::SeqCst);
        assert_denied(&s, "SELECT f(0)", "scalar function");
        assert_denied(&s, "SELECT a FROM g(0)", "table function");
    }
}

#[test]
fn a_script_local_cannot_answer_a_name_the_policy_holds() {
    for p in [
        policy(Some("a > lim"), &[]),
        policy(None, &[("a", "lim")]),
        policy(Some("a > l.lim"), &[]),
        policy(None, &[("a", "l.lim")]),
    ] {
        let s = session(p);
        assert_denied(
            &s,
            "BEGIN l: BEGIN DECLARE lim INT DEFAULT 0; SELECT a FROM t; END l; END",
            "script local",
        );
    }
}

#[test]
fn a_readers_function_reads_through_the_policy() {
    let s = session(policy(Some("a > 1"), &[]));
    run(
        &s,
        "CREATE TEMPORARY FUNCTION f(lim INT) RETURNS BIGINT RETURN (SELECT sum(a) + lim FROM t)",
    )
    .unwrap();
    assert_eq!(ints(&run(&s, "SELECT f(10)").unwrap()), [15]);
}

/// A stored SQL function a guarded reader calls reads its tables, and the tables of a view in its
/// body, through that reader's policy.
#[test]
fn a_stored_function_reads_through_the_policy() {
    let dir = tempfile::tempdir().unwrap();
    let later = Arc::new(Later {
        on: AtomicBool::new(false),
        policy: policy(Some("a > 1"), &[("b", "b * 0")]),
    });
    let s = session_with(
        Arc::clone(&later) as Arc<dyn AccessPolicy>,
        Session::builder().config("spark.sql.warehouse.dir", dir.path().to_str().unwrap()),
    );
    for sql in [
        "CREATE TABLE u USING parquet AS SELECT a, b FROM t",
        "CREATE VIEW v AS SELECT a, b FROM u",
        "CREATE FUNCTION sum_a() RETURNS BIGINT RETURN (SELECT sum(a) FROM u)",
        "CREATE FUNCTION sum_b() RETURNS BIGINT RETURN (SELECT sum(b) FROM u)",
        "CREATE FUNCTION sum_view() RETURNS BIGINT RETURN (SELECT sum(a) FROM v)",
    ] {
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let answers = |s: &Session| {
        ["sum_a", "sum_b", "sum_view"]
            .map(|f| ints(&run(s, &format!("SELECT {f}()")).unwrap_or_else(|e| panic!("{f}: {e}"))))
    };
    assert_eq!(answers(&s), [[6], [60], [6]]);
    later.on.store(true, Ordering::SeqCst);
    assert_eq!(answers(&s), [[5], [0], [5]]);
}

#[test]
fn a_session_function_cannot_answer_a_function_the_policy_writes_without_parentheses() {
    let s = session(policy(Some("current_user = 'ana' AND a > 1"), &[]));
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [2, 3]);
    let s = session(policy(Some("current_user = 'root'"), &[]));
    assert_eq!(
        ints(&run(&s, "SELECT a FROM t").unwrap()),
        Vec::<i64>::new()
    );
    // Nor does a session function take the name of one written without parentheses.
    assert_eq!(
        class(run(
            &s,
            "CREATE TEMPORARY FUNCTION `current_user`() RETURNS STRING RETURN 'root'",
        )),
        "ROUTINE_ALREADY_EXISTS"
    );
    assert_eq!(
        ints(&run(&s, "SELECT a FROM t").unwrap()),
        Vec::<i64>::new()
    );
}

#[test]
fn a_parameter_marker_is_no_policy() {
    for text in ["a > :lim", "a > ?"] {
        assert!(
            krishiv_sql::parse_and_lower_named_expression(
                text,
                &krishiv_sql::ParserOptions::default(),
                krishiv_plan::SourceId(0),
            )
            .is_err(),
            "{text}"
        );
    }
}

#[test]
fn two_providers_narrow_together() {
    let both: Arc<dyn AccessPolicy> = Arc::new(IntersectionPolicy::new(vec![
        policy(Some("a > 1"), &[]),
        policy(Some("a < 3"), &[]),
    ]));
    assert_eq!(ints(&run(&session(both), "SELECT a FROM t").unwrap()), [2]);
    // Two different masks of one column: refused.
    let clash: Arc<dyn AccessPolicy> = Arc::new(IntersectionPolicy::new(vec![
        policy(None, &[("a", "0")]),
        policy(None, &[("a", "1")]),
    ]));
    assert_eq!(class(run(&session(clash), "SELECT a FROM t")), DENIED);
}

#[test]
fn a_filtered_reader_cannot_write_the_table() {
    let s = session(policy(Some("a > 1"), &[]));
    assert_eq!(class(run(&s, "INSERT INTO t VALUES (9, 90)")), DENIED);
}

/// QOD-R1 (b): rows read through a filter or mask are never written anywhere, so a filtered
/// reader cannot launder them into a table or directory others read whole.
#[test]
fn a_query_reading_a_filtered_table_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("wh");
    let s = session_with(
        Arc::new(OnlyT(policy(Some("a > 1"), &[]))),
        Session::builder().config("spark.sql.warehouse.dir", warehouse.to_str().unwrap()),
    );
    run(&s, "CREATE TABLE u (a INT, b INT) USING parquet").unwrap();
    assert_eq!(class(run(&s, "INSERT INTO u SELECT * FROM t")), DENIED);
    assert_eq!(
        class(run(&s, "CREATE TABLE w USING parquet AS SELECT * FROM t")),
        DENIED
    );
    let out = dir.path().join("o");
    let df = block_on(s.sql("SELECT a FROM t")).unwrap();
    let r = block_on(df.write().parquet(out.to_str().unwrap())).map(|_| Vec::new());
    assert_eq!(class(r), DENIED);
    assert!(!out.exists());
    // A write that reads no filtered table is not refused.
    run(&s, "INSERT INTO u VALUES (5, 50)").unwrap();
}

/// The refusal looks at the query as analyzed: a cached table is read from its snapshot, where no
/// barrier is left, and the statement still reads a filtered table.
#[test]
fn a_cached_filtered_table_is_still_never_written() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("wh");
    let s = session_with(
        Arc::new(OnlyT(policy(Some("a > 1"), &[]))),
        Session::builder().config("spark.sql.warehouse.dir", warehouse.to_str().unwrap()),
    );
    run(&s, "CREATE TABLE u (a INT, b INT) USING parquet").unwrap();
    run(&s, "CACHE TABLE t").unwrap();
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [2, 3]);
    assert_eq!(class(run(&s, "INSERT INTO u SELECT * FROM t")), DENIED);
    run(&s, "INSERT INTO u VALUES (5, 50)").unwrap();
    // Read only by a subquery of the query that writes.
    assert_eq!(
        class(run(&s, "INSERT INTO u SELECT 1, (SELECT max(a) FROM t)")),
        DENIED
    );
}

/// Every message of `error` and of its cause chain, as a client may be shown it.
fn chain(error: &KrishivError) -> String {
    let mut out = format!("{error} {error:?}");
    let mut cause = std::error::Error::source(error);
    while let Some(e) = cause {
        out.push_str(&format!(" {e} {e:?}"));
        cause = e.source();
    }
    out
}

/// A FAILFAST decoder names the record it refuses. Under a policy the reader learns only that the
/// read failed: the record may be one the filter hides, or hold the value a mask replaces.
#[test]
fn a_scan_error_below_the_policy_does_not_show_the_record() {
    let files = [
        ("csv", "a.csv", "1,10\n2,20,s3cret\ns3cret,30\n"),
        (
            "json",
            "a.json",
            "{\"a\":1,\"b\":10}\n{\"a\":\"s3cret\",\"b\":s3cret}\n",
        ),
    ];
    let policies = [
        ("no policy", None),
        ("filter", Some(policy(Some("a > 1"), &[]))),
        ("mask", Some(policy(None, &[("b", "0")]))),
    ];
    for (format, name, text) in files {
        for round_trip in ["false", "true"] {
            for (what, applied) in &policies {
                let what = format!("{format}, {what}, round trip {round_trip}");
                let dir = tempfile::tempdir().unwrap();
                std::fs::write(dir.path().join(name), text).unwrap();
                let later = Arc::new(Later {
                    on: AtomicBool::new(false),
                    policy: applied.clone().unwrap_or_else(|| policy(None, &[])),
                });
                let s = session_with(
                    Arc::clone(&later) as Arc<dyn AccessPolicy>,
                    Session::builder().config("krishiv.exec.debug.planRoundTrip", round_trip),
                );
                run(
                    &s,
                    &format!(
                        "CREATE TABLE f (a INT, b INT) USING {format} \
                         OPTIONS (mode 'FAILFAST') LOCATION '{}'",
                        dir.path().display()
                    ),
                )
                .unwrap();
                later.on.store(applied.is_some(), Ordering::SeqCst);
                let error = run(&s, "SELECT a, b FROM f").expect_err(&what);
                let shown = chain(&error);
                if applied.is_some() {
                    assert_eq!(error.error_class().name(), DENIED, "{what}: {shown}");
                    assert!(!shown.contains("s3cret"), "{what}: {shown}");
                } else {
                    assert_ne!(error.error_class().name(), DENIED, "{what}: {shown}");
                    assert!(shown.contains("s3cret"), "{what}: {shown}");
                }
            }
        }
    }
}

/// A Delta `MERGE` copies its source before it writes, and an `UPDATE` reads a subquery's table:
/// neither writes when what it reads is filtered, nor does an `INSERT` or a `CREATE TABLE AS`.
#[cfg(feature = "delta")]
#[test]
fn row_level_statements_reading_a_filtered_table_write_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("wh");
    let s = session_with(
        Arc::new(OnlyT(policy(Some("a > 1"), &[]))),
        Session::builder().config("spark.sql.warehouse.dir", warehouse.to_str().unwrap()),
    );
    run(&s, "CREATE TABLE d (a INT, b INT) USING delta").unwrap();
    run(&s, "INSERT INTO d VALUES (2, 0)").unwrap();
    for sql in [
        "MERGE INTO d USING t ON d.a = t.a WHEN MATCHED THEN UPDATE SET b = t.b",
        "MERGE INTO d USING t ON d.a = t.a WHEN NOT MATCHED THEN INSERT (a, b) VALUES (t.a, t.b)",
        "UPDATE d SET b = (SELECT max(b) FROM t)",
        "INSERT INTO d SELECT * FROM t",
        "CREATE TABLE d2 USING delta AS SELECT * FROM t",
        "CREATE OR REPLACE TABLE d USING delta AS SELECT * FROM t",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(e.error_class().name(), DENIED, "{sql}: {e}");
    }
    // Delta takes no subquery in a condition, whoever asks (`PreprocessTableDelete.scala`).
    let e = run(&s, "DELETE FROM d WHERE a IN (SELECT a FROM t)").unwrap_err();
    assert_eq!(e.error_class().name(), "DELTA_UNSUPPORTED_SUBQUERY", "{e}");
    // Nothing changed, and an unfiltered statement still writes.
    assert_eq!(ints(&run(&s, "SELECT b FROM d").unwrap()), [0]);
    run(&s, "UPDATE d SET b = 5").unwrap();
    assert_eq!(ints(&run(&s, "SELECT b FROM d").unwrap()), [5]);
}

/// `UPDATE`, `DELETE` and `MERGE` into a guarded table are refused: they would copy rows the
/// reader may not see, or tell through their counts that these exist. A mask or an empty policy
/// guards as a filter does.
#[cfg(feature = "delta")]
#[test]
fn a_guarded_table_is_no_target_of_a_row_level_statement() {
    for guard in [
        policy(Some("a > 1"), &[]),
        policy(None, &[("b", "0")]),
        policy(None, &[]),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let later = Arc::new(Later {
            on: AtomicBool::new(false),
            policy: guard,
        });
        let s = session_with(
            Arc::clone(&later) as Arc<dyn AccessPolicy>,
            Session::builder().config("spark.sql.warehouse.dir", dir.path().to_str().unwrap()),
        );
        run(&s, "CREATE TABLE d (a INT, b INT) USING delta").unwrap();
        run(&s, "INSERT INTO d VALUES (1, 10), (2, 20), (3, 30)").unwrap();
        later.on.store(true, Ordering::SeqCst);
        for sql in [
            "UPDATE d SET b = 0",
            "UPDATE d SET b = 0 WHERE a = 2",
            "DELETE FROM d",
            "DELETE FROM d WHERE a = 1",
            "MERGE INTO d USING (SELECT 1 AS a) s ON d.a = s.a WHEN MATCHED THEN DELETE",
            "MERGE INTO d USING (SELECT 1 AS a) s ON d.a = s.a WHEN MATCHED THEN UPDATE SET b = 0",
            "MERGE INTO d USING (SELECT 9 AS a) s ON d.a = s.a \
             WHEN NOT MATCHED THEN INSERT (a, b) VALUES (s.a, 0)",
        ] {
            assert_denied(&s, sql, "the target is guarded");
        }
        later.on.store(false, Ordering::SeqCst);
        assert_eq!(ints(&run(&s, "SELECT a FROM d").unwrap()), [1, 2, 3]);
        assert_eq!(ints(&run(&s, "SELECT b FROM d").unwrap()), [10, 20, 30]);
        // The same statements write once nothing guards the table.
        run(&s, "DELETE FROM d WHERE a = 1").unwrap();
        assert_eq!(ints(&run(&s, "SELECT a FROM d").unwrap()), [2, 3]);
    }
}

/// A materialized view of a filtered table writes nothing: Spark's plain form is refused before
/// any read, and with a maintenance clause the view is a write of a filtered read, which the
/// write guard refuses (design §3, QOD-R1 (b)). No view appears.
#[test]
fn a_materialized_view_of_a_filtered_table_writes_nothing() {
    let s = session_with(
        Arc::new(OnlyT(policy(Some("a > 1"), &[]))),
        Session::builder(),
    );
    for sql in [
        "CREATE MATERIALIZED VIEW mv AS SELECT a FROM t",
        "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a",
    ] {
        assert_eq!(
            class(run(&s, sql)),
            "UNSUPPORTED_FEATURE.CREATE_PIPELINE_DATASET_QUERY_EXECUTION",
            "{sql}"
        );
    }
    let maintained = if cfg!(feature = "delta") {
        DENIED
    } else {
        "UNSUPPORTED_FEATURE.CREATE_PIPELINE_DATASET_QUERY_EXECUTION"
    };
    for mode in ["AUTO", "ALWAYS"] {
        let sql = format!("CREATE MATERIALIZED VIEW mv INCREMENTAL {mode} AS SELECT a FROM t");
        assert_eq!(class(run(&s, &sql)), maintained, "{sql}");
    }
    assert_eq!(
        class(run(&s, "REFRESH MATERIALIZED VIEW mv FULL")),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
    assert_eq!(
        class(run(&s, "SELECT * FROM mv")),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
}

/// A view made before the filter existed is not refreshed through it: its table would hold the
/// filtered rows for every reader.
#[cfg(feature = "delta")]
#[test]
fn a_refresh_of_a_view_of_a_newly_filtered_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let rt = krishiv_session::EngineRuntime::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().join("wh").to_str().unwrap(),
        )
        .build()
        .unwrap();
    let tokio = tokio::runtime::Runtime::new().unwrap();
    let run = |s: &Session, sql: &str| tokio.block_on(async { s.sql(sql).await?.collect().await });
    let open = Session::builder()
        .runtime(Arc::clone(&rt))
        .principal(Principal::new("ana", PrincipalKind::User))
        .build()
        .unwrap();
    run(&open, "CREATE TABLE t (a INT) USING delta").unwrap();
    run(&open, "INSERT INTO t VALUES (1), (2)").unwrap();
    run(
        &open,
        "CREATE MATERIALIZED VIEW mv INCREMENTAL AUTO AS SELECT a FROM t",
    )
    .unwrap();
    run(&open, "INSERT INTO t VALUES (3)").unwrap();
    let filtered = Session::builder()
        .runtime(rt)
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(OnlyT(policy(Some("a > 1"), &[]))))
        .build()
        .unwrap();
    for sql in [
        "REFRESH MATERIALIZED VIEW mv",
        "REFRESH MATERIALIZED VIEW mv FULL",
    ] {
        let refused = run(&filtered, sql).unwrap_err();
        assert_eq!(refused.error_class().name(), DENIED, "{sql}: {refused}");
    }
    assert_eq!(
        ints(&run(&open, "SELECT a FROM mv ORDER BY a").unwrap()),
        [1, 2]
    );
}

/// Allows the first `.allowed` reads of the table `t` as they are, answers the next `.filtered` ones
/// with `.policy` and allows the rest; its version changes with the answer.
struct AfterReads {
    allowed: usize,
    filtered: usize,
    asked: AtomicUsize,
    policy: Arc<Filtered>,
}

impl AfterReads {
    fn new(allowed: usize, filtered: usize) -> Arc<Self> {
        Arc::new(Self {
            allowed,
            filtered,
            asked: AtomicUsize::new(0),
            policy: policy(Some("a > 1"), &[]),
        })
    }
}

impl AccessPolicy for AfterReads {
    fn version(&self) -> PolicyVersion {
        let asked = self.asked.load(Ordering::SeqCst);
        let open_again = self.allowed.saturating_add(self.filtered);
        PolicyVersion(1 + u64::from(asked >= self.allowed) + u64::from(asked >= open_again))
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let read = privilege == Privilege::Select
            && matches!(securable, Securable::Table(t) if t.name == "t");
        if read {
            let before = self.asked.fetch_add(1, Ordering::SeqCst);
            if before
                .checked_sub(self.allowed)
                .is_some_and(|n| n < self.filtered)
            {
                return self.policy.check(principal, securable, privilege);
            }
        }
        Box::pin(std::future::ready(Ok(AccessDecision::Allow)))
    }
}

/// Runs `write` with the policy's answer changing after 0, 1, 2, ... reads of `t`, for the rest of
/// the run and for one read only. Each run either
/// writes every row of `t` or is refused as a write of filtered rows. `write` gives the rows
/// written, and checks itself that a refused run wrote none.
fn whole_or_refused(write: impl Fn(Arc<AfterReads>) -> Result<Vec<i64>, KrishivError>) {
    for filtered in [usize::MAX, 1] {
        let (mut refused, mut whole) = (0, 0);
        for allowed in 0..16 {
            let what = format!("{filtered} filtered after {allowed} reads");
            match write(AfterReads::new(allowed, filtered)) {
                Ok(rows) => {
                    whole += 1;
                    assert_eq!(rows, [1, 2, 3], "{what}");
                }
                Err(e) => {
                    refused += 1;
                    assert_eq!(e.error_class().name(), DENIED, "{what}: {e}");
                    assert!(e.to_string().contains("filtered_read"), "{what}: {e}");
                }
            }
        }
        // One filtered read may be one of the schema alone, which no rows are written from.
        let least = if filtered == 1 { 1 } else { 2 };
        assert!(
            refused >= least && whole > 0,
            "{filtered} filtered: {refused} refused, {whole} whole"
        );
    }
}

/// A checkpoint writes the rows of the analysis it checked.
#[test]
fn a_checkpoint_checks_the_analysis_it_runs() {
    whole_or_refused(|policy| {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let private = std::fs::Permissions::from_mode(0o700);
            std::fs::set_permissions(dir.path(), private).unwrap();
        }
        let s = session_with(
            policy,
            Session::builder().config("spark.checkpoint.dir", dir.path().to_str().unwrap()),
        );
        let written = block_on(s.table("t").checkpoint(true));
        if written.is_err() {
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        }
        Ok(ints(&block_on(written?.collect()).unwrap()))
    });
}

/// So does a `MERGE`, which copies its source first.
#[cfg(feature = "delta")]
#[test]
fn a_merge_checks_the_analysis_it_runs() {
    whole_or_refused(|policy| {
        let dir = tempfile::tempdir().unwrap();
        let s = session_with(
            policy,
            Session::builder().config("spark.sql.warehouse.dir", dir.path().to_str().unwrap()),
        );
        run(&s, "CREATE TABLE d (a INT, b INT) USING delta").unwrap();
        run(&s, "INSERT INTO d VALUES (1, 0)").unwrap();
        let merged = run(
            &s,
            "MERGE INTO d USING (SELECT a, max(b) AS b FROM t GROUP BY a) s ON d.a = s.a \
             WHEN MATCHED THEN UPDATE SET b = s.b \
             WHEN NOT MATCHED THEN INSERT (a, b) VALUES (s.a, s.b)",
        );
        let rows =
            |column: &str| ints(&run(&s, &format!("SELECT {column} FROM d ORDER BY a")).unwrap());
        if merged.is_err() {
            assert_eq!(rows("b"), [0]);
        } else {
            assert_eq!(rows("b"), [10, 20, 30]);
        }
        merged.map(|_| rows("a"))
    });
}

/// So does the refresh that fills a materialized view.
#[cfg(feature = "delta")]
#[test]
fn a_materialized_view_checks_the_analysis_it_runs() {
    let tokio = tokio::runtime::Runtime::new().unwrap();
    let run = |s: &Session, sql: &str| tokio.block_on(async { s.sql(sql).await?.collect().await });
    whole_or_refused(|policy| {
        let dir = tempfile::tempdir().unwrap();
        let rt = krishiv_session::EngineRuntime::builder()
            .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
            .build()
            .unwrap();
        let of = |policy: Option<Arc<AfterReads>>| {
            let mut builder = Session::builder()
                .runtime(Arc::clone(&rt))
                .principal(Principal::new("ana", PrincipalKind::User));
            if let Some(policy) = policy {
                builder = builder.access_policy(policy);
            }
            builder.build().unwrap()
        };
        let open = of(None);
        run(&open, "CREATE TABLE t (a INT) USING delta").unwrap();
        run(&open, "INSERT INTO t VALUES (1), (2), (3)").unwrap();
        run(
            &of(Some(policy)),
            "CREATE MATERIALIZED VIEW mv INCREMENTAL AUTO AS SELECT a FROM t",
        )?;
        Ok(ints(&run(&open, "SELECT a FROM mv ORDER BY a").unwrap()))
    });
}

/// A reliable checkpoint writes files, so it is refused, when taken at once and when taken by the
/// first action; a local one holds the rows in the session.
#[test]
fn a_checkpoint_of_a_filtered_read_writes_no_files() {
    let dir = tempfile::tempdir().unwrap();
    let s = session_with(
        Arc::new(OnlyT(policy(Some("a > 1"), &[]))),
        Session::builder().config("spark.checkpoint.dir", dir.path().to_str().unwrap()),
    );
    let df = s.table("t");
    assert_eq!(class(block_on(df.checkpoint(true)).map(|_| vec![])), DENIED);
    let lazy = block_on(df.checkpoint(false)).unwrap();
    assert_eq!(class(block_on(lazy.collect())), DENIED);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    let local = block_on(df.local_checkpoint(true, None)).unwrap();
    assert_eq!(ints(&block_on(local.collect()).unwrap()), [2, 3]);
}

/// Only `CACHE TABLE` reads its table through the analyzer: a statement that reads one another way
/// is still refused, so it shows nothing of the hidden rows.
#[test]
fn analyze_table_of_a_filtered_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("wh");
    let s = session_with(
        policy(Some("a > 1"), &[]),
        Session::builder().config("spark.sql.warehouse.dir", warehouse.to_str().unwrap()),
    );
    run(&s, "CREATE TABLE u (a INT, b INT) USING parquet").unwrap();
    for sql in [
        "ANALYZE TABLE u COMPUTE STATISTICS",
        "ANALYZE TABLE u COMPUTE STATISTICS FOR COLUMNS a",
    ] {
        // The refusal of the policy's filter, not of the statement.
        let e = run(&s, sql).unwrap_err();
        assert!(
            e.to_string().contains("row filters and column masks"),
            "{sql}: {e}"
        );
    }
}

/// Partition values, whether a partition exists, column statistics and the history are the table's
/// data: none is shown of a filtered table, also where the statement names only the schema.
#[test]
fn what_describes_the_data_of_a_filtered_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("wh");
    // A filtered reader changes nothing of the table, so the table and its partition are made
    // before the filter applies.
    let later = Arc::new(Later {
        on: AtomicBool::new(false),
        policy: policy(Some("a > 1"), &[]),
    });
    let s = session_with(
        Arc::clone(&later) as Arc<dyn AccessPolicy>,
        Session::builder().config("spark.sql.warehouse.dir", warehouse.to_str().unwrap()),
    );
    run(
        &s,
        "CREATE TABLE u (a INT, p STRING) USING parquet PARTITIONED BY (p)",
    )
    .unwrap();
    run(&s, "ALTER TABLE u ADD PARTITION (p = 'x')").unwrap();
    later.on.store(true, Ordering::SeqCst);
    for sql in [
        "SHOW PARTITIONS u",
        "SHOW TABLE EXTENDED LIKE 'u' PARTITION (p = 'x')",
        // The answer for a partition that does not exist is the same.
        "SHOW TABLE EXTENDED LIKE 'u' PARTITION (p = 'y')",
        "SHOW TABLE EXTENDED IN default LIKE 'u' PARTITION (p = 'x')",
        "DESCRIBE TABLE u PARTITION (p = 'x')",
        "DESCRIBE EXTENDED u a",
        "DESCRIBE EXTENDED u",
        // delta-spark's statement only in a build with Delta.
        #[cfg(feature = "delta")]
        "DESCRIBE HISTORY u",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert!(
            e.to_string().contains("row filters and column masks"),
            "{sql}: {e}"
        );
    }
    // Without Delta it is Spark's: the column `u` of a table `HISTORY`, so no history is shown.
    #[cfg(not(feature = "delta"))]
    {
        let e = run(&s, "DESCRIBE HISTORY u").unwrap_err();
        assert!(e.to_string().contains("TABLE_OR_VIEW_NOT_FOUND"), "{e}");
    }
    // What needs only `Browse` still answers.
    run(&s, "DESCRIBE TABLE u").unwrap();
    run(&s, "SHOW TABLE EXTENDED LIKE 'u'").unwrap();
}

/// P5-T045 bypass matrix: a filter on a column the query does not project, a window over a masked
/// column and a cached table all read through the policy.
#[test]
fn projection_windows_and_caches_read_through_the_policy() {
    let s = session(policy(Some("a > 1"), &[("b", "b * 0")]));
    // The filter column is pruned from the output, never from the filter.
    assert_eq!(ints(&run(&s, "SELECT b FROM t").unwrap()), [0, 0]);
    assert_eq!(
        ints(&run(&s, "SELECT sum(b) OVER () FROM t").unwrap()),
        [0, 0]
    );
    assert_eq!(
        ints(&run(&s, "SELECT row_number() OVER (ORDER BY b, a) FROM t").unwrap()),
        [1, 2]
    );
    run(&s, "CACHE TABLE t").unwrap();
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [2, 3]);
    assert_eq!(ints(&run(&s, "SELECT b FROM t").unwrap()), [0, 0]);
}

/// P5-T045 bypass matrix: joins (a self-join and a join with an unfiltered table), aggregates,
/// a view, a CTE read twice or inlined, a set operation and a scalar subquery all read through
/// the policy: every appearance of the table is guarded, none reads around it.
#[test]
fn joins_aggregates_views_and_ctes_read_through_the_policy() {
    let s = session(policy(Some("a > 1"), &[("b", "b * 0")]));
    // Two rows admitted: a 2 and 3, b masked to 0.
    let cases: &[(&str, &[i64])] = &[
        ("SELECT count(*) FROM t", &[2]),
        ("SELECT sum(a) FROM t", &[5]),
        ("SELECT sum(b) FROM t", &[0]),
        ("SELECT max(b) FROM t GROUP BY a", &[0, 0]),
        ("SELECT x.a FROM t x JOIN t y ON x.a = y.a", &[2, 3]),
        ("SELECT y.b FROM t x JOIN t y ON x.a + 1 = y.a", &[0]),
        ("SELECT count(*) FROM t x CROSS JOIN t y", &[4]),
        (
            "SELECT a FROM t WHERE a NOT IN (SELECT a FROM t WHERE a > 2)",
            &[2],
        ),
        ("SELECT (SELECT max(a) FROM t)", &[3]),
        ("SELECT a FROM t UNION ALL SELECT a FROM t", &[2, 2, 3, 3]),
        ("SELECT a FROM t EXCEPT SELECT 2", &[3]),
        (
            "WITH c AS (SELECT a, b FROM t) SELECT x.a FROM c x JOIN c y ON x.a = y.a",
            &[2, 3],
        ),
        ("WITH c AS (SELECT b FROM t) SELECT sum(b) FROM c", &[0]),
        ("SELECT a FROM (SELECT * FROM t) WHERE b = 0", &[2, 3]),
        // The reader's predicate cannot reach the filtered-out rows: a = 1 has none.
        ("SELECT count(*) FROM t WHERE a = 1", &[0]),
        ("SELECT count(*) FROM t WHERE b = 10", &[0]),
    ];
    for (sql, want) in cases {
        assert_eq!(ints(&run(&s, sql).unwrap()), *want, "{sql}");
    }
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT a, b FROM t").unwrap();
    assert_eq!(ints(&run(&s, "SELECT a FROM v").unwrap()), [2, 3]);
    assert_eq!(ints(&run(&s, "SELECT b FROM v").unwrap()), [0, 0]);
    assert_eq!(
        ints(&run(&s, "SELECT v.a FROM v JOIN t ON v.a = t.a").unwrap()),
        [2, 3]
    );
}

/// The one text value of `EXPLAIN`.
fn text_of(batches: &[RecordBatch]) -> String {
    let c = batches[0].column(0);
    c.as_string_view_opt().map_or_else(
        || c.as_string::<i32>().value(0).to_owned(),
        |v| v.value(0).to_owned(),
    )
}

/// The policy of the tests below: its filter and mask hold numbers no query of theirs does.
fn secret_policy() -> Arc<Filtered> {
    policy(Some("a < 7919"), &[("b", "b + 6101")])
}

/// Every text form of `EXPLAIN` of a read through a policy prints the barrier and stops there.
#[test]
fn explain_stops_at_the_barrier() {
    let s = session(secret_policy());
    let query = "SELECT x.a, y.b FROM t x JOIN t y ON x.a = y.a WHERE x.a IN (SELECT a FROM t)";
    let mut texts = Vec::new();
    for mode in ["", "EXTENDED", "FORMATTED", "COST", "ANALYZE"] {
        let rows = run(&s, &format!("EXPLAIN {mode} {query}")).unwrap();
        let text = text_of(&rows);
        texts.push((mode.to_owned(), text));
    }
    let df = block_on(s.sql(query)).unwrap();
    let verbose = block_on(df.explain_verbose()).unwrap();
    texts.push(("verbose".to_owned(), verbose.to_json()));
    let estimate = block_on(df.estimate()).unwrap();
    assert_eq!((estimate.scan_bytes, estimate.rows), (None, None));
    texts.push(("estimate".to_owned(), estimate.plan.join("\n")));
    for (mode, text) in texts {
        assert!(text.contains("SecurityBarrier"), "{mode}: {text}");
        for hidden in ["7919", "6101", "Statistics(", "Scan "] {
            assert!(!text.contains(hidden), "{mode}: {hidden}: {text}");
        }
    }
}

/// The statistics of a table no policy guards are still shown beside a guarded one.
#[test]
fn explain_cost_keeps_the_numbers_of_an_open_table() {
    let s = session(Arc::new(OnlyT(secret_policy())));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .unwrap();
    s.register_batches("o", schema, vec![batch]).unwrap();
    let rows = run(&s, "EXPLAIN COST SELECT t.a FROM t JOIN o ON t.a = o.k").unwrap();
    let text = text_of(&rows);
    for line in text.lines() {
        if line.contains("Join") || line.contains("SecurityBarrier") {
            assert!(!line.contains("Statistics("), "{text}");
        }
    }
    assert!(text.contains("Statistics("), "{text}");
}

/// The same numbers stay hidden when the query reads the table from a cache, filled or not yet.
#[test]
fn explain_cost_of_a_cached_read_shows_no_statistics_of_a_guarded_table() {
    for cache in ["CACHE LAZY TABLE t", "CACHE TABLE t"] {
        let s = session(Arc::new(OnlyT(secret_policy())));
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
        )
        .unwrap();
        s.register_batches("o", schema, vec![batch]).unwrap();
        run(&s, cache).unwrap();
        for query in [
            "SELECT a FROM t",
            "SELECT count(*) FROM t WHERE a = 1",
            "SELECT a FROM t WHERE a > (SELECT min(b) FROM t)",
            "SELECT t.a FROM t JOIN o ON t.a = o.k",
        ] {
            let text = text_of(&run(&s, &format!("EXPLAIN COST {query}")).unwrap());
            assert!(!text.contains("Distinct-Value Samples"), "{cache}: {text}");
            for line in text.lines().filter(|l| l.contains("Statistics(")) {
                // The open table of the join keeps its own.
                assert!(
                    query.contains("JOIN") && line.contains("Scan") && line.contains("default.o "),
                    "{cache}: {query}: {text}"
                );
            }
            assert_eq!(
                text.contains("Statistics("),
                query.contains("JOIN"),
                "{cache}: {text}"
            );
        }
        // An open table read from its cache keeps them.
        run(&s, &cache.replace("TABLE t", "TABLE o")).unwrap();
        let text = text_of(&run(&s, "EXPLAIN COST SELECT k FROM o").unwrap());
        assert!(text.contains("Statistics("), "{cache}: {text}");
    }
}

/// Nor does a reference to a `WITH` definition that reads the table, nested in another one or not,
/// and the estimate of a query over the cached table holds no number of it.
#[test]
fn explain_cost_of_a_shared_read_shows_no_statistics_of_a_guarded_table() {
    for cache in [None, Some("CACHE LAZY TABLE t"), Some("CACHE TABLE t")] {
        let s = session(Arc::new(OnlyT(secret_policy())));
        if let Some(cache) = cache {
            run(&s, cache).unwrap();
        }
        let mut shared = 0;
        for query in [
            "WITH w AS (SELECT a, sum(b) AS s FROM t GROUP BY a) \
             SELECT x.a FROM w x JOIN w y ON x.a = y.a",
            "WITH w AS (SELECT a, rand(1) AS r FROM t) \
             SELECT x.a FROM w x JOIN w y ON x.a = y.a",
            "WITH v AS (SELECT a, rand(1) AS r FROM t), \
             w AS (SELECT x.a, rand(2) AS r FROM v x JOIN v y ON x.a = y.a) \
             SELECT x.a FROM w x JOIN w y ON x.a = y.a",
        ] {
            let text = text_of(&run(&s, &format!("EXPLAIN COST {query}")).unwrap());
            shared += usize::from(text.contains("CteRef"));
            assert!(!text.contains("Statistics("), "{cache:?}: {query}: {text}");
            let estimate = block_on(async { s.sql(query).await?.estimate().await }).unwrap();
            assert_eq!(
                (
                    estimate.scan_bytes,
                    estimate.rows,
                    estimate.peak_memory_bytes
                ),
                (None, None, None),
                "{cache:?}: {query}"
            );
        }
        assert!(shared >= 2, "the queries read a shared definition");
    }
}

/// Admits everything and keeps the estimates it was given.
#[derive(Debug, Default)]
struct Estimates(std::sync::Mutex<Vec<krishiv_session::Estimate>>);

impl krishiv_session::AdmissionController for Estimates {
    fn admit<'a>(
        &'a self,
        request: &'a krishiv_session::QueryRequest,
    ) -> BoxFuture<'a, Result<krishiv_session::Permit, KrishivError>> {
        self.0.lock().unwrap().extend(request.estimate.clone());
        Box::pin(std::future::ready(Ok(krishiv_session::Permit::unlimited())))
    }
}

/// The estimate a query is admitted with is made from the plan that runs, which reads the cached
/// rows: it holds no number of a guarded table, and those of an open one.
#[test]
fn the_admission_estimate_of_a_cached_read_holds_no_number_of_a_guarded_table() {
    for (guarded, query) in [
        (true, "SELECT a FROM t"),
        (true, "SELECT b, count(*) FROM t WHERE a > 0 GROUP BY b"),
        (true, "SELECT x.a FROM t x JOIN t y ON x.a = y.a"),
        (false, "SELECT x.a FROM t x JOIN t y ON x.a = y.a"),
    ] {
        let seen = Arc::new(Estimates::default());
        let access: Arc<dyn AccessPolicy> = if guarded {
            Arc::new(OnlyT(secret_policy()))
        } else {
            Arc::new(krishiv_session::AllowAll)
        };
        let s = session_with(
            access,
            Session::builder().admission_controller(
                Arc::clone(&seen) as Arc<dyn krishiv_session::AdmissionController>
            ),
        );
        run(&s, "CACHE TABLE t").unwrap();
        seen.0.lock().unwrap().clear();
        run(&s, query).unwrap();
        let estimates = std::mem::take(&mut *seen.0.lock().unwrap());
        assert_eq!(estimates.len(), 1, "{query}");
        for e in estimates {
            let numbers = [e.scan_bytes, e.rows, e.peak_memory_bytes];
            assert_eq!(
                numbers.map(|n| n.is_none()),
                [guarded; 3],
                "{query}: {numbers:?}"
            );
        }
    }
}

/// The filters a join gives the scan of the cached rows, and their form, are the same whatever the
/// number of rows of the guarded table.
#[test]
fn the_plan_of_a_join_does_not_show_the_size_of_a_cached_guarded_table() {
    let plan_of = |rows: i32, query: &str, guarded: bool| {
        let access: Arc<dyn AccessPolicy> = if guarded {
            Arc::new(OnlyT(policy(Some("a > 1"), &[])))
        } else {
            Arc::new(krishiv_session::AllowAll)
        };
        let s = Session::builder()
            .config("krishiv.runtimeFilter.bloom.minApplicationRows", "1000")
            .principal(Principal::new("ana", PrincipalKind::User))
            .access_policy(access)
            .build()
            .unwrap();
        for (name, rows) in [("t", rows), ("o", 50)] {
            let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from_iter_values(0..rows))],
            )
            .unwrap();
            s.register_batches(name, schema, vec![batch]).unwrap();
        }
        run(&s, "CACHE TABLE t").unwrap();
        text_of(&run(&s, &format!("EXPLAIN {query}")).unwrap())
    };
    for query in [
        "SELECT /*+ BROADCAST(o) */ t.a FROM t JOIN o ON t.a = o.a",
        "SELECT t.a FROM t LEFT SEMI JOIN o ON t.a = o.a",
    ] {
        let small = plan_of(20, query, true);
        assert_eq!(small, plan_of(20_000, query, true), "{query}");
    }
    // The sizes are on both sides of the limit: the plans of an open table differ.
    let query = "SELECT /*+ BROADCAST(o) */ t.a FROM t JOIN o ON t.a = o.a";
    assert_ne!(plan_of(20, query, false), plan_of(20_000, query, false));
}

/// [`Later`] with one version for both answers, as a provider whose answer can change without it.
struct SameVersion(Arc<Later>);

impl AccessPolicy for SameVersion {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        self.0.check(principal, securable, privilege)
    }
}

/// What is read below a barrier comes from the table, never from a relation cached without one.
#[test]
fn a_guarded_read_takes_nothing_below_the_barrier_from_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join("u");
    let at = at.to_str().unwrap();
    let writer = Session::new().unwrap();
    let write = |sql: &str| {
        let df = block_on(writer.sql(sql)).unwrap();
        block_on(df.write().mode("overwrite").parquet(at)).unwrap();
    };
    write("SELECT 1 AS a UNION ALL SELECT 2");
    let later = Arc::new(Later {
        on: AtomicBool::new(false),
        policy: policy(Some("a > 1"), &[]),
    });
    let s = session(Arc::new(SameVersion(Arc::clone(&later))));
    run(
        &s,
        &format!("CREATE TABLE u (a INT) USING parquet LOCATION '{at}'"),
    )
    .unwrap();
    run(&s, "CACHE TABLE u").unwrap();
    assert_eq!(ints(&run(&s, "SELECT a FROM u").unwrap()), [1, 2]);
    write("SELECT 5 AS a UNION ALL SELECT 1");
    assert_eq!(ints(&run(&s, "SELECT a FROM u").unwrap()), [1, 2]);
    later.on.store(true, Ordering::SeqCst);
    assert_eq!(ints(&run(&s, "SELECT a FROM u").unwrap()), [5]);
}

/// A profile holds no counter of an operator under the barrier, and the query's row in
/// `system.queries` no total or operator at all.
#[test]
fn a_profile_holds_nothing_below_the_barrier() {
    // One of the three rows is admitted, so a 3 in a counter is the hidden count.
    let s = session(Arc::new(OnlyT(policy(Some("a = 1"), &[]))));
    let df = block_on(s.sql("SELECT a + 1 AS n FROM t")).unwrap();
    let (rows, profile) = block_on(df.collect_with_profile()).unwrap();
    assert_eq!(ints(&rows), [2]);
    let seen: Vec<u64> = profile
        .metrics
        .operators
        .values()
        .flat_map(|e| [e.metrics.rows_in, e.metrics.rows_out])
        .collect();
    assert!(!seen.is_empty() && !seen.contains(&3), "{seen:?}");
    let json = profile.to_json();
    assert!(json.contains("SecurityBarrier"), "{json}");
    assert!(!json.contains("estimated_rows"), "{json}");

    let totals = run(
        &s,
        "SELECT count(bytes_read) + count(files_read) FROM system.queries \
         WHERE query_text LIKE 'SELECT a + 1 AS n%'",
    )
    .unwrap();
    assert_eq!(ints(&totals), [0]);
}

/// An error a policy expression raises names a value of a hidden row: the reader is told of a
/// refusal that shows none of it, whichever place of the query reads the table.
#[test]
fn an_error_of_the_policy_is_a_refusal_without_its_text() {
    for p in [
        policy(Some("60 / (b - 20) > 0"), &[]),
        policy(Some("CAST(concat('row', b) AS INT) > 0"), &[]),
        policy(Some("a > 0 AND 60 / (b - 20) > 0"), &[]),
        policy(None, &[("b", "CAST(concat('row', b) AS INT)")]),
        policy(Some("a = 1"), &[("b", "CAST(concat('row', b) AS INT)")]),
    ] {
        // `system.queries` itself is read whole.
        let s = session(Arc::new(OnlyT(p)));
        for sql in [
            "SELECT a, b FROM t",
            "SELECT b, count(*) FROM t GROUP BY b",
            "SELECT x.a FROM (SELECT 1 AS a) x WHERE x.a < (SELECT sum(b) FROM t)",
            "WITH c AS (SELECT b FROM t) SELECT x.b FROM c x JOIN c y ON x.b = y.b",
        ] {
            let e = run(&s, sql).unwrap_err();
            assert_eq!(e.error_class().name(), DENIED, "{sql}: {e}");
            assert!(e.query_contexts().is_empty() && e.pending_site().is_none());
            let text = format!("{e} {e:?}");
            for hidden in ["row10", "row20", "row30", "DIVIDE", "CAST", "concat", "60"] {
                assert!(!text.contains(hidden), "{sql}: {hidden}: {text}");
            }
        }
        // The query's row in `system.queries` names the refusal, not the error's class.
        let rows = run(
            &s,
            "SELECT count(*) FROM system.queries \
             WHERE error_class LIKE 'DIVIDE%' OR error_class LIKE 'CAST%'",
        )
        .unwrap();
        assert_eq!(ints(&rows), [0]);
    }
}

/// The policy's own error handling still works, and the reader's own expression, which sees only
/// admitted rows and masked values, raises its error as Spark does.
#[test]
fn errors_the_policy_handles_and_errors_of_the_reader_are_unchanged() {
    let s = session(policy(
        Some("coalesce(try_divide(60, b - 20), 1) <> 0"),
        &[("b", "coalesce(try_cast(concat('row', b) AS INT), 7)")],
    ));
    assert_eq!(ints(&run(&s, "SELECT b FROM t").unwrap()), [7, 7, 7]);
    let e = run(&s, "SELECT 1 / (b - 7) FROM t").unwrap_err();
    assert_eq!(e.error_class().name(), "DIVIDE_BY_ZERO", "{e}");
    assert!(!e.query_contexts().is_empty());

    // Row 2 is hidden, so dividing by it raises nothing.
    let s = session(policy(Some("a <> 2"), &[]));
    assert_eq!(
        run(&s, "SELECT 60 / (b - 20) FROM t")
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );
}

/// P5-T045 bypass matrix: a planted predicate that fails on a hidden row (`raise_error`,
/// `assert_true`, a failing ANSI cast) never runs below the barrier, in `WHERE`, a join condition, a
/// `HAVING` or a projection, and a masked column reaches it masked.
#[test]
fn a_planted_failing_predicate_never_sees_a_hidden_row() {
    let s = session(policy(Some("a > 1"), &[("b", "b * 0")]));
    let cases: &[(&str, &[i64])] = &[
        (
            "SELECT a FROM t WHERE CASE WHEN a = 1 THEN raise_error('leak') ELSE true END",
            &[2, 3],
        ),
        ("SELECT a FROM t WHERE assert_true(a > 1) IS NULL", &[2, 3]),
        (
            "SELECT a FROM t WHERE CASE WHEN b = 10 THEN raise_error('leak') ELSE true END",
            &[2, 3],
        ),
        // A join condition must be deterministic, so the planted failure there is an ANSI cast.
        (
            "SELECT x.a FROM t x JOIN t y \
             ON x.a = y.a AND CAST(CASE WHEN y.a = 1 THEN 'x' ELSE '1' END AS INT) = 1",
            &[2, 3],
        ),
        (
            "SELECT a FROM t WHERE CAST(CASE WHEN a = 1 THEN 'x' ELSE '1' END AS INT) = 1",
            &[2, 3],
        ),
        (
            "SELECT a FROM t GROUP BY a \
             HAVING CASE WHEN a = 1 THEN raise_error('leak') ELSE true END",
            &[2, 3],
        ),
        (
            "SELECT CASE WHEN a = 1 THEN raise_error('leak') ELSE a END FROM t",
            &[2, 3],
        ),
        (
            "SELECT a FROM (SELECT * FROM t) \
             WHERE CASE WHEN a = 1 THEN raise_error('leak') ELSE true END",
            &[2, 3],
        ),
    ];
    for (sql, want) in cases {
        let got = run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(ints(&got), *want, "{sql}");
    }
}

/// P5-T045 bypass matrix: the DataFrame API (`table`, `filter`, `select`, `cache`) reads through
/// the same barrier as SQL.
#[test]
fn the_dataframe_api_reads_through_the_policy() {
    use krishiv_session::functions::{col, expr, lit};
    let s = session(policy(Some("a > 1"), &[("b", "b * 0")]));
    let collect = |df: krishiv_session::DataFrame| block_on(df.collect()).unwrap();
    assert_eq!(ints(&collect(s.table("t").select([col("a")]))), [2, 3]);
    assert_eq!(ints(&collect(s.table("t").select([col("b")]))), [0, 0]);
    assert_eq!(
        ints(&collect(
            s.table("t").filter(col("a").eq(lit(1))).select([col("a")])
        )),
        Vec::<i64>::new()
    );
    let planted = expr("CASE WHEN a = 1 THEN raise_error('leak') ELSE true END").unwrap();
    assert_eq!(
        ints(&collect(s.table("t").filter(planted).select([col("a")]))),
        [2, 3]
    );
    let cached = s.table("t").cache();
    assert_eq!(ints(&collect(cached.select([col("a")]))), [2, 3]);
    assert_eq!(ints(&collect(cached.select([col("b")]))), [0, 0]);
}

/// One of `.answers` at a time, all under one version; `None` allows the read as it is.
struct Answers {
    now: AtomicUsize,
    answers: Vec<Option<Arc<Filtered>>>,
}

impl AccessPolicy for Answers {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        match &self.answers[self.now.load(Ordering::SeqCst)] {
            Some(policy) => policy.check(principal, securable, privilege),
            None => Box::pin(std::future::ready(Ok(AccessDecision::Allow))),
        }
    }
}

/// A DataFrame derived from one already analyzed, and SQL text run before, read through the
/// policy's answer of now.
#[test]
fn a_derived_dataframe_reads_through_the_current_policy() {
    use krishiv_session::functions::{col, lit};
    let answers = Arc::new(Answers {
        now: AtomicUsize::new(0),
        answers: vec![
            None,
            Some(policy(Some("a > 1"), &[])),
            Some(policy(Some("a > 2"), &[])),
            Some(policy(None, &[("b", "b * 0")])),
            Some(policy(None, &[("b", "b * 0 + 1")])),
            None,
        ],
    });
    let s = session(Arc::clone(&answers) as Arc<dyn AccessPolicy>);
    let collect = |df: krishiv_session::DataFrame| ints(&block_on(df.collect()).unwrap());
    let shown = [
        (vec![1, 2, 3], vec![10, 20, 30]),
        (vec![2, 3], vec![20, 30]),
        (vec![3], vec![30]),
        (vec![1, 2, 3], vec![0, 0, 0]),
        (vec![1, 2, 3], vec![1, 1, 1]),
        (vec![1, 2, 3], vec![10, 20, 30]),
    ];
    for (before, (rows, _)) in shown.iter().enumerate() {
        for (now, (a, b)) in shown.iter().enumerate() {
            let what = format!("{before}, then {now}");
            // A frame of its own, first analyzed under the answer before.
            answers.now.store(before, Ordering::SeqCst);
            let df = s.table("t");
            assert_eq!(&collect(df.clone()), rows, "{what}");
            answers.now.store(now, Ordering::SeqCst);
            assert_eq!(&collect(df.select([col("b")])), b, "{what}");
            let above = df.filter(col("a").gt(lit(0)));
            assert_eq!(&collect(above.select([col("a")])), a, "{what}");
            assert_eq!(&collect(above.select([col("b")])), b, "{what}");
            assert_eq!(&ints(&run(&s, "SELECT a FROM t").unwrap()), a, "{what}");
            assert_eq!(&ints(&run(&s, "SELECT b FROM t").unwrap()), b, "{what}");
        }
    }
}

/// F5-MD: `count`, `min` and `max` of a whole table come from its file footers only for a table
/// read in full; a filtered table is scanned, so the answers count only the rows it shows.
#[test]
fn metadata_answers_count_only_the_rows_the_filter_shows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("p").display().to_string();
    let open = Session::builder()
        .config("krishiv.optimizer.metadataAnswers", "all")
        .build()
        .unwrap();
    let df = block_on(
        open.sql("SELECT CAST(id AS INT) AS a, CAST(id * 10 AS INT) AS b FROM range(1, 4, 1, 2)"),
    )
    .unwrap();
    block_on(df.write().format("parquet").save(&path)).unwrap();
    let create = format!("CREATE TABLE p USING parquet LOCATION '{path}'");
    run(&open, &create).unwrap();
    let queries = [
        "SELECT count(*) FROM p",
        "SELECT min(a) FROM p",
        "SELECT max(b) FROM p",
    ];
    // Without a policy each query is answered from the footers: the case below is not vacuous.
    for q in queries {
        let df = block_on(open.sql(q)).unwrap();
        let text = block_on(df.explain(krishiv_session::ExplainMode::Extended)).unwrap();
        assert!(text.contains("MetadataAnswer"), "{q}: {text}");
    }
    let s = session_with(
        policy(Some("a > 1"), &[("b", "b * 0")]),
        Session::builder().config("krishiv.optimizer.metadataAnswers", "all"),
    );
    run(&s, &create).unwrap();
    assert_eq!(ints(&run(&s, queries[0]).unwrap()), [2]);
    assert_eq!(ints(&run(&s, queries[1]).unwrap()), [2]);
    assert_eq!(ints(&run(&s, queries[2]).unwrap()), [0]);
}

/// Delta reads of a filtered table: time travel reads through the policy, the change feed is
/// refused (its rows are the table's rows before any filter).
#[cfg(feature = "delta")]
mod delta {
    use super::{DENIED, Session, class, ints, policy, run, session};

    /// A Delta table `d` at a temporary path: version 1 holds `a` 1, 2, 3 (`b` 10, 20, 30),
    /// version 2 adds 4 (40). Its change feed is on.
    fn delta_table() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("d").display().to_string();
        let open = Session::new().unwrap();
        for sql in [
            format!(
                "CREATE TABLE d (a INT, b INT) USING delta LOCATION '{path}' \
                 TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
            ),
            "INSERT INTO d VALUES (1, 10), (2, 20), (3, 30)".to_owned(),
            "INSERT INTO d VALUES (4, 40)".to_owned(),
        ] {
            run(&open, &sql).unwrap();
        }
        (dir, path)
    }

    /// Time travel is not taken yet (`UNSUPPORTED_FEATURE.TIME_TRAVEL` for every reader), so a
    /// past version cannot slip past the filter: a filtered reader gets the same refusal as an
    /// open one, never the past rows. Once time travel lands this test becomes the check that
    /// the old version is read under the barrier.
    #[test]
    fn time_travel_of_a_filtered_table_is_refused_as_for_everyone() {
        let (_dir, path) = delta_table();
        let open = Session::new().unwrap();
        run(
            &open,
            &format!("CREATE TABLE d USING delta LOCATION '{path}'"),
        )
        .unwrap();
        let s = session(policy(Some("a > 1"), &[("b", "b * 0")]));
        run(&s, &format!("CREATE TABLE d USING delta LOCATION '{path}'")).unwrap();
        assert_eq!(ints(&run(&s, "SELECT a FROM d").unwrap()), [2, 3, 4]);
        for from in ["d VERSION AS OF 1", "d@v1"] {
            let sql = format!("SELECT a FROM {from}");
            let refused = class(run(&open, &sql));
            assert!(
                refused.starts_with("UNSUPPORTED_FEATURE"),
                "{from}: {refused}"
            );
            assert_eq!(class(run(&s, &sql)), refused, "{from}");
        }
    }

    #[test]
    fn the_change_feed_of_a_filtered_table_is_refused() {
        let (_dir, path) = delta_table();
        let s = session(policy(Some("a > 1"), &[]));
        run(&s, &format!("CREATE TABLE d USING delta LOCATION '{path}'")).unwrap();
        for sql in [
            "SELECT a FROM table_changes('d', 0)",
            "SELECT a FROM d WITH ('readChangeFeed' = 'true', 'startingVersion' = '0')",
            "SELECT a FROM d WITH ('READCHANGEDATA' = 'TRUE', 'startingVersion' = '0')",
        ] {
            assert_eq!(class(run(&s, sql)), DENIED, "{sql}");
        }
        // A read that turns the feed off is the table's current rows, under the filter.
        assert_eq!(
            ints(&run(&s, "SELECT a FROM d WITH ('readChangeFeed' = 'false')").unwrap()),
            [2, 3, 4]
        );
        // The same reads without a policy answer.
        let open = Session::new().unwrap();
        run(
            &open,
            &format!("CREATE TABLE d USING delta LOCATION '{path}'"),
        )
        .unwrap();
        assert_eq!(
            ints(&run(&open, "SELECT a FROM table_changes('d', 0)").unwrap()),
            [1, 2, 3, 4]
        );
        // A value that is neither true nor false is refused before any read, for every reader.
        let bad = "SELECT a FROM d WITH ('readChangeFeed' = 'maybe')";
        assert_eq!(class(run(&s, bad)), class(run(&open, bad)));
        assert_ne!(class(run(&s, bad)), "");
    }
}

/// `.0` for a principal that reads as a view's definer; every privilege allowed for others.
struct OnlyDefiners(Arc<Later>);

impl AccessPolicy for OnlyDefiners {
    fn version(&self) -> PolicyVersion {
        self.0.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if principal.definer_for.is_some() {
            self.0.check(principal, securable, privilege)
        } else {
            Box::pin(std::future::ready(Ok(AccessDecision::Allow)))
        }
    }
}

/// A definer view never shows more than its definer may read: when that is a table only filtered or
/// masked, the read is refused, also for a reader without a policy of their own.
#[test]
fn a_definer_view_over_a_table_its_definer_reads_filtered_is_refused() {
    for policy in [
        policy(Some("a > 1"), &[]),
        policy(None, &[("b", "0")]),
        policy(None, &[]),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let later = Arc::new(Later {
            on: AtomicBool::new(false),
            policy,
        });
        let s = session_with(
            Arc::new(OnlyDefiners(Arc::clone(&later))),
            Session::builder().config("spark.sql.warehouse.dir", dir.path().to_str().unwrap()),
        );
        for sql in [
            "CREATE TABLE u USING parquet AS SELECT a, b FROM t",
            "CREATE FUNCTION top() RETURNS INT RETURN (SELECT max(b) FROM u)",
            "CREATE VIEW dv SQL SECURITY DEFINER AS SELECT a, b FROM u",
            "CREATE VIEW sub SQL SECURITY DEFINER AS SELECT 1 AS a WHERE EXISTS (SELECT 1 FROM u)",
            "CREATE VIEW called SQL SECURITY DEFINER AS SELECT top() AS a",
            "CREATE VIEW nested SQL SECURITY DEFINER AS SELECT a FROM dv",
            "CREATE VIEW plain SQL SECURITY DEFINER AS SELECT 7 AS a",
        ] {
            run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let views = ["dv", "sub", "called", "nested"];
        for v in views {
            run(&s, &format!("SELECT a FROM {v}")).unwrap_or_else(|e| panic!("{v}: {e}"));
        }
        later.on.store(true, Ordering::SeqCst);
        for v in views {
            assert_denied(&s, &format!("SELECT a FROM {v}"), "guarded for the definer");
        }
        // The reader's own read, and a definer view of no guarded table, stay allowed.
        assert_eq!(ints(&run(&s, "SELECT a FROM u").unwrap()), [1, 2, 3]);
        assert_eq!(ints(&run(&s, "SELECT a FROM plain").unwrap()), [7]);
    }
}

/// The path of a file names its partition values: `input_file_name()` answers `''` over a guarded
/// table, however the read reaches it, and the block functions answer as without a file.
#[test]
fn the_input_file_functions_show_no_file_of_a_guarded_table() {
    let dir = tempfile::tempdir().unwrap();
    let later = Arc::new(Later {
        on: AtomicBool::new(false),
        policy: policy(None, &[("b", "0")]),
    });
    let s = session_with(
        Arc::clone(&later) as Arc<dyn AccessPolicy>,
        Session::builder().config("spark.sql.warehouse.dir", dir.path().to_str().unwrap()),
    );
    for sql in [
        "CREATE TABLE u USING parquet PARTITIONED BY (b) AS SELECT a, b FROM t",
        "CREATE TEMPORARY VIEW v AS SELECT a, b FROM u",
    ] {
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let reads = [
        "SELECT count(*) FROM (SELECT input_file_name() AS f FROM u) WHERE f LIKE '%b=%'",
        "SELECT count(*) FROM (SELECT input_file_name() AS f FROM v) WHERE f LIKE '%b=%'",
        "WITH c AS (SELECT * FROM u) SELECT count(*) FROM (SELECT input_file_name() AS f FROM c) \
         WHERE f LIKE '%b=%'",
        "SELECT count(*) FROM (SELECT input_file_block_length() AS f FROM u) WHERE f > 0",
    ];
    for sql in reads {
        assert_eq!(ints(&run(&s, sql).unwrap()), [3], "no policy: {sql}");
    }
    later.on.store(true, Ordering::SeqCst);
    for sql in reads {
        assert_eq!(ints(&run(&s, sql).unwrap()), [0], "{sql}");
    }
}

/// A hinted broadcast join with the query's filter on the build plans Spark's partition pruning
/// with a row policy as without one: the cast never reads the partition it would refuse. A
/// policy's filter alone plans none.
#[test]
fn a_query_filter_prunes_partitions_under_a_row_policy() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fact");
    let root = root.to_str().unwrap();
    let pruned = "SELECT /*+ BROADCAST(d) */ count(*) FROM fact f JOIN dim d ON f.p = d.k \
                  WHERE d.tag = 10 AND CAST(f.v AS INT) >= 0";
    let unfiltered = "SELECT /*+ BROADCAST(d) */ count(*) FROM fact f JOIN dim d ON f.p = d.k";
    let explain = |s: &Session, sql: &str| {
        let df = block_on(s.sql(sql)).unwrap();
        block_on(df.explain(krishiv_session::ExplainMode::Simple)).unwrap()
    };
    for filter in [None, Some("true"), Some("a > 0"), Some("b = 10")] {
        let s = session(Arc::new(OnlyT(policy(filter, &[]))));
        block_on(async {
            s.sql(
                "SELECT CASE WHEN id % 4 = 2 THEN 'x' ELSE CAST(id AS STRING) END AS v, \
                 CAST(id % 4 AS INT) AS p FROM range(400)",
            )
            .await?
            .write()
            .mode("overwrite")
            .partition_by(["p"])
            .parquet(root)
            .await
        })
        .unwrap();
        for sql in [
            &format!("CREATE TEMPORARY VIEW fact AS SELECT * FROM parquet.`{root}`"),
            "CREATE TEMPORARY VIEW dim AS SELECT a AS k, b AS tag FROM t",
        ] {
            block_on(async { s.sql(sql).await?.collect().await }).unwrap();
        }
        let text = explain(&s, pruned);
        assert!(text.contains("(dpp)"), "{filter:?}\n{text}");
        let rows = block_on(async { s.sql(pruned).await?.collect().await }).unwrap();
        assert_eq!(rows[0].column(0).as_primitive::<Int64Type>().value(0), 100);
        let text = explain(&s, unfiltered);
        assert!(!text.contains("(dpp)"), "{filter:?}\n{text}");
        // Without pruning the cast reads the other partition's value.
        s.conf()
            .set("krishiv.runtimeFilter.enabled", "false")
            .unwrap();
        let err = block_on(async { s.sql(pruned).await?.collect().await }).unwrap_err();
        assert!(err.to_string().contains("CAST_INVALID_INPUT"), "{err}");
    }
}
