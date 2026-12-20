// SPDX-License-Identifier: Apache-2.0
//! E14 (design `0.3.3-E14-row-filters-masks.md`): row filters and column masks a policy answers
//! with `AllowWith` are applied to every read of the table, and a policy that cannot be applied
//! as written is a denial that shows none of its text.
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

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
    run(
        &s,
        "CREATE TEMPORARY FUNCTION abs(x INT) RETURNS INT RETURN 100",
    )
    .ok();
    assert_eq!(ints(&run(&s, "SELECT a FROM t").unwrap()), [2, 3]);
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
        "DESCRIBE HISTORY u",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert!(
            e.to_string().contains("row filters and column masks"),
            "{sql}: {e}"
        );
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
