// SPDX-License-Identifier: Apache-2.0
//! Python UDFs end to end with a Rust fake runtime (P2-T059 unit 1): a
//! registered UDF resolves by name, is extracted into a `PythonEval` node,
//! and its calls reach the session's runtime by name and version, in slices
//! of at most `spark.sql.execution.arrow.maxRecordsPerBatch` rows, with the
//! results kept in row order. The embedded Python runtime is unit 2.
#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    reason = "test code: a poisoned lock in the fake runtime fails the test"
)]

use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, InternalError};
use krishiv_exec::python_eval::{PreparedUdf, UdfCallSpec, UdfRuntime};
use krishiv_plan::PythonEvalType;
use krishiv_session::{PythonUdfDef, Session};
use krishiv_types::DataType;

/// What the fake saw: each prepared `(name, version)` and each call's rows.
#[derive(Debug, Default)]
struct Seen {
    prepared: Vec<(String, u32)>,
    /// Each prepared call's argument types.
    arg_types: Vec<Vec<DataType>>,
    calls: Vec<usize>,
}

/// `x + 1` over one `bigint` argument (a NULL stays NULL); fails a call
/// whose first value is `fail_on`.
#[derive(Debug)]
struct PlusOne {
    seen: Arc<Mutex<Seen>>,
    fail_on: Option<i64>,
}

impl UdfRuntime for PlusOne {
    fn prepare(&self, spec: &UdfCallSpec) -> krishiv_exec::Result<Arc<dyn PreparedUdf>> {
        self.seen
            .lock()
            .unwrap()
            .prepared
            .push((spec.name.clone(), spec.version));
        self.seen
            .lock()
            .unwrap()
            .arg_types
            .push(spec.arg_types.clone());
        Ok(Arc::new(Prepared {
            seen: Arc::clone(&self.seen),
            fail_on: self.fail_on,
        }))
    }
}

struct Prepared {
    seen: Arc<Mutex<Seen>>,
    fail_on: Option<i64>,
}

impl PreparedUdf for Prepared {
    fn call(&self, args: RecordBatch) -> BoxFuture<'static, krishiv_exec::Result<ArrayRef>> {
        self.seen.lock().unwrap().calls.push(args.num_rows());
        // An argument of another type gives NULLs (the literal-argument test reads only its type).
        let x = args
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .cloned()
            .unwrap_or_else(|| Int64Array::new_null(args.num_rows()));
        let fail = self
            .fail_on
            .is_some_and(|v| !x.is_empty() && x.value(0) == v);
        Box::pin(async move {
            if fail {
                return Err(InternalError {
                    message: "the UDF raised".to_owned(),
                }
                .into());
            }
            let out: Int64Array = x.iter().map(|v| v.map(|v| v + 1)).collect();
            Ok(Arc::new(out) as ArrayRef)
        })
    }
}

fn plus_one_def(name: &str) -> PythonUdfDef {
    PythonUdfDef {
        name: name.to_owned(),
        eval_type: PythonEvalType::ArrowBatched,
        return_type: DataType::Long,
        deterministic: true,
        thread_safe: true,
    }
}

fn session(fail_on: Option<i64>) -> (Session, Arc<Mutex<Seen>>) {
    let session = Session::new().unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    session.set_python_udf_runtime(Arc::new(PlusOne {
        seen: Arc::clone(&seen),
        fail_on,
    }));
    (session, seen)
}

/// The query's `bigint` column values, in row order.
async fn longs(session: &Session, sql: &str) -> Vec<Option<i64>> {
    let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            c.iter().collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn a_projection_calls_the_udf_by_name_and_version() {
    let (s, seen) = session(None);
    let entry = s.register_python_udf(plus_one_def("py_plus"));
    assert_eq!(entry.version, 1);
    let got = longs(&s, "SELECT py_plus(id) FROM range(5) ORDER BY 1").await;
    assert_eq!(got, (1..=5).map(Some).collect::<Vec<_>>());
    let seen = seen.lock().unwrap();
    assert!(
        seen.prepared
            .iter()
            .all(|p| p == &("py_plus".to_owned(), 1)),
        "{:?}",
        seen.prepared
    );
    assert_eq!(seen.calls.iter().sum::<usize>(), 5);
}

#[tokio::test]
async fn a_filter_on_the_udf_keeps_the_matching_rows() {
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let got = longs(
        &s,
        "SELECT id FROM range(10) WHERE py_plus(id) > 7 ORDER BY id",
    )
    .await;
    assert_eq!(got, vec![Some(7), Some(8), Some(9)]);
}

#[tokio::test]
async fn calls_are_sliced_to_max_records_per_batch_and_rows_stay_in_order() {
    let (s, seen) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    s.conf()
        .set("spark.sql.execution.arrow.maxRecordsPerBatch", "3")
        .unwrap();
    // No ORDER BY: one source, so the rows must come back in input order.
    let got = longs(&s, "SELECT py_plus(id) FROM range(0, 10, 1, 1)").await;
    assert_eq!(got, (1..=10).map(Some).collect::<Vec<_>>());
    let calls = seen.lock().unwrap().calls.clone();
    assert!(calls.iter().all(|&n| n <= 3), "{calls:?}");
    assert_eq!(calls.iter().sum::<usize>(), 10);
}

#[tokio::test]
async fn calls_get_exactly_max_records_rows_per_partition_whatever_the_input_batches() {
    // Spark cuts a partition into batches of exactly `maxRecordsPerBatch`
    // rows and sends the rest last (research/spark-notes/python-udf-batching.md;
    // a pandas UDF sees `len(series)`).
    let (s, seen) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    s.conf()
        .set("spark.sql.execution.arrow.maxRecordsPerBatch", "10")
        .unwrap();
    let got = longs(&s, "SELECT py_plus(id) FROM range(0, 25, 1, 1)").await;
    assert_eq!(got, (1..=25).map(Some).collect::<Vec<_>>());
    assert_eq!(seen.lock().unwrap().calls, vec![10, 10, 5]);
    // Across the engine's 4,096-row input batches too.
    seen.lock().unwrap().calls.clear();
    s.conf()
        .set("spark.sql.execution.arrow.maxRecordsPerBatch", "3000")
        .unwrap();
    let got = longs(&s, "SELECT py_plus(id) FROM range(0, 10000, 1, 1)").await;
    assert_eq!(got.len(), 10_000);
    assert_eq!(seen.lock().unwrap().calls, vec![3000, 3000, 3000, 1000]);
}

#[tokio::test]
async fn a_collected_range_keeps_its_order_through_calls_on_many_slices() {
    // Spark collects a range's partitions in order, and a Python UDF keeps
    // each partition's order: the rows come back in range order, as a plain
    // collected `range` does here (several producing drivers once appended
    // their slices in completion order).
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    s.conf()
        .set("spark.sql.execution.arrow.maxRecordsPerBatch", "1000")
        .unwrap();
    for _ in 0..3 {
        let got = longs(&s, "SELECT py_plus(id) FROM range(0, 50000, 1, 12)").await;
        assert_eq!(got, (1..=50_000).map(Some).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn a_limit_over_calls_on_a_range_takes_its_first_rows() {
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    s.conf()
        .set("spark.sql.execution.arrow.maxRecordsPerBatch", "1000")
        .unwrap();
    let got = longs(&s, "SELECT py_plus(id) FROM range(0, 50000, 1, 12) LIMIT 5").await;
    assert_eq!(got, (1..=5).map(Some).collect::<Vec<_>>());
}

#[tokio::test]
async fn an_aggregate_over_calls_on_a_range_reads_their_results_in_parallel() {
    // Nothing above the calls needs the range's order, so their results are
    // read by several drivers (design P2-T059 §6.3: one reader made the
    // aggregate a serial stage that capped the pool's scaling).
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    s.conf()
        .set("spark.sql.execution.arrow.maxRecordsPerBatch", "1000")
        .unwrap();
    let sql = "SELECT sum(py_plus(id)) FROM range(0, 100000, 1, 12)";
    assert_eq!(longs(&s, sql).await, vec![Some(5_000_050_000)]);
    let text: String = s
        .sql(&format!("EXPLAIN ANALYZE {sql}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
        .flat_map(|b| {
            let c = b.column(0);
            (0..c.len())
                .map(|i| match c.data_type() {
                    arrow_schema::DataType::Utf8View => c.as_string_view().value(i).to_owned(),
                    _ => c.as_string::<i32>().value(i).to_owned(),
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>()
        .join("\n");
    let reader = text
        .lines()
        .find(|l| l.contains("SharedSource"))
        .unwrap_or_else(|| panic!("no shared source in {text}"));
    assert!(!reader.contains(" 1 driver)"), "{reader}");
}

#[tokio::test]
async fn a_re_registration_is_called_at_its_new_version() {
    let (s, seen) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let second = s.register_python_udf(plus_one_def("py_plus"));
    assert_eq!(second.version, 2);
    let _ = longs(&s, "SELECT py_plus(id) FROM range(2)").await;
    let seen = seen.lock().unwrap();
    assert!(
        seen.prepared.iter().all(|p| p.1 == 2),
        "{:?}",
        seen.prepared
    );
}

#[tokio::test]
async fn an_error_in_one_call_fails_the_query() {
    let (s, _) = session(Some(0));
    s.register_python_udf(plus_one_def("py_plus"));
    let df = s
        .sql("SELECT py_plus(id) FROM range(0, 10, 1, 1)")
        .await
        .unwrap();
    assert!(df.collect().await.is_err());
}

#[tokio::test]
async fn without_a_runtime_the_query_fails_with_udf_not_available() {
    let s = Session::new().unwrap();
    s.register_python_udf(plus_one_def("py_plus"));
    let err = match s.sql("SELECT py_plus(id) FROM range(3)").await {
        Ok(df) => df.collect().await.unwrap_err(),
        Err(e) => e,
    };
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivUdfNotAvailable,
        "{err}"
    );
}

#[tokio::test]
async fn another_session_does_not_see_the_udf() {
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let other = Session::new().unwrap();
    assert!(other.sql("SELECT py_plus(1)").await.is_err());
}

/// Rows the fake was called on, over all calls.
fn rows_called(seen: &Arc<Mutex<Seen>>) -> usize {
    seen.lock().unwrap().calls.iter().sum()
}

#[tokio::test]
async fn a_call_inside_case_runs_on_every_row_as_in_spark() {
    // Spark's ExtractPythonUDFs evaluates the call below the projection:
    // the branch not taken still calls the UDF.
    let (s, seen) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let got = longs(
        &s,
        "SELECT CASE WHEN id < 3 THEN py_plus(id) ELSE 0L END FROM range(0, 10, 1, 1)",
    )
    .await;
    assert_eq!(got[..3], [Some(1), Some(2), Some(3)]);
    assert_eq!(rows_called(&seen), 10);
}

#[tokio::test]
async fn a_call_over_a_call_stacks_two_nodes() {
    let (s, seen) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let got = longs(&s, "SELECT py_plus(py_plus(id)) FROM range(0, 4, 1, 1)").await;
    assert_eq!(got, vec![Some(2), Some(3), Some(4), Some(5)]);
    assert_eq!(rows_called(&seen), 8, "each level runs over every row");
}

#[tokio::test]
async fn equal_calls_are_evaluated_once() {
    let (s, seen) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let batches = s
        .sql("SELECT py_plus(id) AS a, py_plus(id) AS b FROM range(0, 5, 1, 1)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
    assert_eq!(rows_called(&seen), 5);
}

#[tokio::test]
async fn a_call_in_a_grouping_key_is_evaluated_below_the_aggregate() {
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let got = longs(
        &s,
        "SELECT count(*) FROM range(10) GROUP BY py_plus(id) % 2 ORDER BY 1",
    )
    .await;
    assert_eq!(got, vec![Some(5), Some(5)]);
}

#[tokio::test]
async fn a_call_that_is_a_grouping_key_can_be_selected() {
    // Python's `groupBy(udf(x)).agg(...)`: the key is the call and so is an output.
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let got = longs(
        &s,
        "SELECT py_plus(id) AS k, count(*) FROM range(3) GROUP BY py_plus(id) ORDER BY 1",
    )
    .await;
    assert_eq!(got, vec![Some(1), Some(2), Some(3)]);
}

/// Two-argument `x + y` registered as `py_add` (both `bigint`).
fn add_def() -> PythonUdfDef {
    PythonUdfDef {
        name: "py_add".to_owned(),
        eval_type: PythonEvalType::ArrowBatched,
        return_type: DataType::Long,
        deterministic: true,
        thread_safe: true,
    }
}

#[tokio::test]
async fn a_call_reading_one_side_of_an_outer_join_is_evaluated_below_it() {
    // Spark 4.2.0 accepts `f(a.id) = b.id` for every join type
    // (research/spark-notes/python-udf-errors.md §2).
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let got = longs(
        &s,
        "SELECT b.id FROM range(3) a LEFT JOIN range(3) b ON py_plus(a.id) = b.id ORDER BY a.id",
    )
    .await;
    assert_eq!(got, vec![Some(1), Some(2), None]);
}

#[tokio::test]
async fn a_call_over_a_call_on_each_side_of_an_outer_join_is_evaluated_below_it() {
    // The outer call reads the inner call's column, in neither side's layout
    // (review H1); each side's nest is still one-sided, so Spark accepts it.
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let got = longs(
        &s,
        "SELECT b.id FROM range(3) a LEFT JOIN range(5) b \
         ON py_plus(py_plus(a.id)) = py_plus(py_plus(b.id)) - 1 ORDER BY a.id",
    )
    .await;
    assert_eq!(got, vec![Some(1), Some(2), Some(3)]);
}

#[tokio::test]
async fn a_call_reading_both_sides_of_an_inner_join_filters_above_it() {
    // Spark's `ExtractPythonUDFFromJoinCondition`: an inner join's conjuncts
    // that call a UDF over both sides become a filter above the join; the
    // other conjuncts stay the join's condition.
    let (s, _) = session(None);
    s.register_python_udf(add_def());
    let got = longs(
        &s,
        "SELECT a.id FROM range(4) a JOIN range(4) b \
         ON py_add(a.id, b.id) = 3 AND py_add(b.id, b.id) >= 2 AND a.id < 3 AND b.id >= 0 \
         ORDER BY a.id",
    )
    .await;
    // (a, b) with a + b = 3, b >= 1, a < 3: (0, 3), (1, 2), (2, 1).
    assert_eq!(got, vec![Some(0), Some(1), Some(2)]);
    // The plan (review N2): the UDF conjuncts filter above the join, over a
    // PythonEval of the joined rows; the join keeps the other conjuncts.
    let text = s
        .sql(
            "EXPLAIN SELECT a.id FROM range(4) a JOIN range(4) b \
             ON py_add(a.id, b.id) = 3 AND py_add(b.id, b.id) >= 2 AND a.id < 3 AND b.id >= 0",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let plan = format!("{text:?}");
    let at = |needle: &str| plan.find(needle);
    let (filter, eval, join) = (at("Filter"), at("PythonEval"), at("Join"));
    assert!(
        filter.is_some() && eval.is_some() && join.is_some() && filter < eval && eval < join,
        "{plan}"
    );
}

#[tokio::test]
async fn a_call_reading_both_sides_of_an_outer_join_is_refused_with_its_join_type() {
    let (s, _) = session(None);
    s.register_python_udf(add_def());
    for (join, name) in [
        ("LEFT JOIN", "LEFT OUTER"),
        ("RIGHT JOIN", "RIGHT OUTER"),
        ("FULL JOIN", "FULL OUTER"),
        ("LEFT SEMI JOIN", "LEFT SEMI"),
        ("LEFT ANTI JOIN", "LEFT ANTI"),
    ] {
        let sql =
            format!("SELECT a.id FROM range(3) a {join} range(3) b ON py_add(a.id, b.id) = 2");
        let err = match s.sql(&sql).await {
            Ok(df) => df.collect().await.unwrap_err(),
            Err(e) => e,
        };
        assert_eq!(
            err.error_class(),
            ErrorClass::UnsupportedFeaturePythonUdfInOnClause,
            "{join}: {err}"
        );
        assert!(err.to_string().contains(name), "{join}: {err}");
    }
}

/// An unregistered UDF (a DataFrame-side `udf(...)` call, design unit 2c (a)):
/// its version has the top bit set.
const ANON: u32 = 0x8000_0001;

#[tokio::test]
async fn an_unregistered_call_resolves_by_its_encoded_name_and_shows_its_own() {
    an_unregistered_call_resolves(None).await;
}

/// Spark 3.5 has no `session` namespace for SQL text, but a DataFrame-side call still resolves.
#[tokio::test]
async fn an_unregistered_call_resolves_on_the_spark_3_5_profile() {
    an_unregistered_call_resolves(Some(krishiv_plan::analyzer::SparkProfile::V3_5)).await;
}

async fn an_unregistered_call_resolves(profile: Option<krishiv_plan::analyzer::SparkProfile>) {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let mut b = Session::builder();
    if let Some(p) = profile {
        b = b.profile(p);
    }
    let s = b.build().unwrap();
    s.set_python_udf_runtime(Arc::new(PlusOne {
        seen: Arc::clone(&seen),
        fail_on: None,
    }));
    let call = krishiv_session::functions::python_udf_call(
        &plus_one_def("<lambda>"),
        ANON,
        [krishiv_session::functions::col("id")],
    )
    .unwrap();
    let df = s.range(0, 3, 1, None).select([call]);
    let schema = df.schema().await.unwrap();
    assert_eq!(schema.field(0).name(), "<lambda>(id)");
    let batches = df.collect().await.unwrap();
    let got: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            c.iter().collect::<Vec<_>>()
        })
        .collect();
    let mut got = got;
    got.sort_unstable();
    assert_eq!(got, vec![Some(1), Some(2), Some(3)]);
    let seen = seen.lock().unwrap();
    assert!(
        seen.prepared
            .iter()
            .all(|p| p == &("<lambda>".to_owned(), ANON)),
        "{:?}",
        seen.prepared
    );
}

#[tokio::test]
async fn an_unregistered_call_prints_its_display_name_in_every_plan_and_error() {
    // Review 2c I2: the encoded name (NUL-separated fields) never shows. Spark
    // builds the `PythonUDF` at once, so even its parsed plan shows the name.
    let (s, _) = session(None);
    let call = |arg: &str| {
        krishiv_session::functions::python_udf_call(
            &plus_one_def("<lambda>"),
            ANON,
            [krishiv_session::functions::col(arg)],
        )
        .unwrap()
    };
    let text = s
        .range(0, 3, 1, None)
        .select([call("id")])
        .explain(krishiv_session::ExplainMode::Extended)
        .await
        .unwrap();
    assert!(!text.contains('\0'), "{text:?}");
    assert!(text.contains("<lambda>(id)"), "{text}");
    let parsed = text
        .split("== Analyzed Logical Plan ==")
        .next()
        .unwrap_or_default();
    assert!(parsed.contains("<lambda>"), "{parsed}");
    // An error over an unresolved argument, raised before the call resolves.
    let err = s
        .range(0, 3, 1, None)
        .select([call("missing")])
        .collect()
        .await
        .unwrap_err();
    assert!(!err.to_string().contains('\0'), "{err:?}");
    assert_eq!(
        err.error_class(),
        ErrorClass::UnresolvedColumnWithSuggestion,
        "{err}"
    );
}

#[tokio::test]
async fn an_unregistered_call_is_not_reachable_by_its_display_name_from_sql() {
    let (s, _) = session(None);
    let err = s
        .sql("SELECT `<lambda>`(id) FROM range(1)")
        .await
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::UnresolvedRoutine, "{err}");
}

#[tokio::test]
async fn a_registered_udf_is_called_and_shown_by_its_registered_name() {
    // Spark's `PythonUDF` carries the registered name and prints it as made
    // (PySpark 4.2.0 `sql/udf.py:621-631`: `stringLengthString(test)`).
    let (s, seen) = session(None);
    s.register_python_udf(plus_one_def("PyPlus"));
    let df = s.sql("SELECT pyplus(id) FROM range(2)").await.unwrap();
    assert_eq!(df.schema().await.unwrap().field(0).name(), "PyPlus(id)");
    df.collect().await.unwrap();
    let seen = seen.lock().unwrap();
    assert!(
        seen.prepared.iter().all(|p| p == &("PyPlus".to_owned(), 1)),
        "{:?}",
        seen.prepared
    );
}

/// A builtin-qualified call never reaches a Python UDF (Spark 3.5.7, 4.1.0,
/// 4.2.0 and 4.3.0 runs): `builtin.py` is `UNRESOLVED_ROUTINE`, and
/// `system.builtin.py` falls to the session catalog as a two-part namespace.
/// `system.session.py` reaches it.
#[tokio::test]
async fn a_builtin_qualified_call_does_not_reach_a_python_udf() {
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    for sql in ["SELECT builtin.py_plus(1)", "SELECT BUILTIN.py_plus(1)"] {
        let e = s.sql(sql).await.unwrap_err();
        assert_eq!(e.error_class().name(), "UNRESOLVED_ROUTINE", "{sql}: {e}");
    }
    let e = s.sql("SELECT system.builtin.py_plus(1)").await.unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "REQUIRES_SINGLE_PART_NAMESPACE",
        "{e}"
    );
    assert_eq!(
        longs(&s, "SELECT system.session.py_plus(id) FROM range(1)").await,
        [Some(1)]
    );
}

/// R1-E-1: a literal argument of a type the raise analysis does not list (a date, a timestamp, a
/// binary or interval value, a folded cast) is typed by its value, as Spark 4.2.0 passes it.
#[tokio::test]
async fn a_literal_argument_of_any_type_is_typed_by_its_value() {
    let (s, seen) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let sql = "SELECT py_plus(DATE'2024-01-02', CAST('2024-01-02' AS DATE), TIMESTAMP_NTZ'2024-01-02 03:04:05', \
               X'0102', INTERVAL '1' DAY, NULL)";
    assert_eq!(longs(&s, sql).await, vec![None]);
    let types = seen.lock().unwrap().arg_types.clone();
    assert_eq!(
        types,
        vec![vec![
            DataType::Date,
            DataType::Date,
            DataType::TimestampNtz,
            DataType::Binary,
            DataType::DayTimeInterval {
                start: krishiv_types::DayTimeField::Day,
                end: krishiv_types::DayTimeField::Day,
            },
            DataType::Null,
        ]]
    );
}

/// R1-E-6: a sort key calling a Python UDF is computed by a `PythonEval` below the sort.
#[tokio::test]
async fn a_sort_by_a_udf_call_orders_by_its_results() {
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_plus"));
    let got = longs(&s, "SELECT id FROM range(5) ORDER BY py_plus(-id)").await;
    assert_eq!(got, (0..5).rev().map(Some).collect::<Vec<_>>());
}

/// The rows of a statement's first (string) column.
async fn strings(session: &Session, sql: &str) -> Vec<String> {
    let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0);
            match c.as_string_opt::<i32>() {
                Some(c) => c.iter().map(|v| v.unwrap_or_default().to_owned()).collect(),
                None => c
                    .as_string_view()
                    .iter()
                    .map(|v| v.unwrap_or_default().to_owned())
                    .collect::<Vec<_>>(),
            }
        })
        .collect()
}

/// R1-E-4: a registered Python UDF is listed (lower-cased, as Spark's registry stores names),
/// described and dropped as Spark 4.2.0 does it
/// (`SHOW USER FUNCTIONS`, `functionExists`, `DESCRIBE FUNCTION`, `DROP TEMPORARY FUNCTION`).
#[tokio::test]
async fn a_registered_udf_is_listed_described_and_dropped() {
    let (s, _) = session(None);
    s.register_python_udf(plus_one_def("py_Plus"));
    assert_eq!(
        strings(&s, "SHOW USER FUNCTIONS LIKE 'py_*'").await,
        vec!["py_plus"]
    );
    assert!(s.catalog().function_exists("PY_PLUS").await.unwrap());
    assert_eq!(
        strings(&s, "DESCRIBE FUNCTION EXTENDED py_plus").await,
        vec![
            "Function: spark_catalog.session.py_plus",
            "Class: org.apache.spark.sql.classic.UDFRegistration",
            "Usage: N/A.",
            "Extended Usage:\n    No example/argument for py_plus.\n",
        ]
    );
    // Spark 4.2.0 describes the session-qualified names as the bare one.
    for name in [
        "session.py_plus",
        "system.session.py_plus",
        "SESSION.PY_PLUS",
    ] {
        assert_eq!(
            strings(&s, &format!("DESCRIBE FUNCTION {name}")).await[0],
            "Function: spark_catalog.session.py_plus"
        );
    }
    s.sql("DROP TEMPORARY FUNCTION py_plus").await.unwrap();
    let call = s.sql("SELECT py_plus(1)").await;
    assert_eq!(
        call.err().map(|e| e.error_class()),
        Some(ErrorClass::UnresolvedRoutine)
    );
    assert!(!s.catalog().function_exists("py_plus").await.unwrap());
    s.sql("DROP TEMPORARY FUNCTION IF EXISTS py_plus")
        .await
        .unwrap();
    let again = s.sql("DROP TEMPORARY FUNCTION py_plus").await;
    assert_eq!(
        again.err().map(|e| e.error_class()),
        Some(ErrorClass::RoutineNotFound)
    );
}

/// A Rust scalar UDF the session holds (neither a SQL nor a Python function).
#[derive(Debug)]
struct Echo;

impl krishiv_session::ScalarUdf for Echo {
    fn name(&self) -> &str {
        "echo"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &krishiv_session::Signature {
        static SIG: std::sync::OnceLock<krishiv_session::Signature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| {
            krishiv_session::Signature::Exact(vec![krishiv_session::UdfInputType::Exact(
                DataType::Date,
            )])
        })
    }

    fn return_field(
        &self,
        _: &[krishiv_session::ArgField],
    ) -> Result<krishiv_session::ReturnField, krishiv_session::UdfError> {
        Ok(krishiv_session::ReturnField {
            data_type: DataType::Date,
            nullable: true,
        })
    }

    fn properties(&self) -> krishiv_session::UdfProperties {
        krishiv_session::UdfProperties {
            deterministic: true,
            null_handling: krishiv_session::NullHandling::Strict,
        }
    }

    fn invoke(
        &self,
        args: &[krishiv_session::UdfArg<'_>],
        _: usize,
        _: &krishiv_session::InvokeContext,
    ) -> Result<ArrayRef, krishiv_session::UdfError> {
        Ok(args[0].array())
    }
}

/// `DESCRIBE FUNCTION` of a session function that is neither a SQL nor a Python function (a Rust
/// UDF) is refused as unsupported rather than described as a Python one; the UDF still runs on a
/// `lit(Literal)` argument.
#[tokio::test]
async fn describing_a_rust_udf_is_unsupported() {
    use krishiv_session::functions::lit;
    let (s, _) = session(None);
    s.register_udf(Echo).unwrap();
    let err = s.sql("DESCRIBE FUNCTION echo").await.err().unwrap();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{err}"
    );
    let df = s
        .range(0, 1, 1, None)
        .select([krishiv_session::functions::call_udf(
            "echo",
            [lit(krishiv_plan::Literal::Date(19_723))],
        )
        .alias("d")]);
    let batches = df.collect().await.unwrap();
    let d = batches[0]
        .column(0)
        .as_primitive::<arrow_array::types::Date32Type>();
    assert_eq!(d.value(0), 19_723);
}

/// Review of 8e1e3b01f, finding 2: `DESCRIBE FUNCTION` of a Python UDF follows the session's Spark profile.
/// Real runs of 3.5.10, 4.0.5, 4.1.4 and 4.2.1 (`spark.udf.register('py_plus', ..)`): the name is qualified
/// (`spark_catalog.session.`) from 4.2 only, and the class is in the `classic` package from 4.0.
#[tokio::test]
async fn describe_function_of_a_udf_follows_the_profile() {
    use krishiv_plan::analyzer::SparkProfile;
    for (profile, function, class) in [
        (
            SparkProfile::V3_5,
            "Function: py_plus",
            "Class: org.apache.spark.sql.UDFRegistration",
        ),
        (
            SparkProfile::V4_0,
            "Function: py_plus",
            "Class: org.apache.spark.sql.classic.UDFRegistration",
        ),
        (
            SparkProfile::V4_1,
            "Function: py_plus",
            "Class: org.apache.spark.sql.classic.UDFRegistration",
        ),
        (
            SparkProfile::V4_2,
            "Function: spark_catalog.session.py_plus",
            "Class: org.apache.spark.sql.classic.UDFRegistration",
        ),
    ] {
        let s = Session::builder().profile(profile).build().unwrap();
        s.set_python_udf_runtime(Arc::new(PlusOne {
            seen: Arc::new(Mutex::new(Seen::default())),
            fail_on: None,
        }));
        s.register_python_udf(plus_one_def("py_plus"));
        assert_eq!(
            strings(&s, "DESCRIBE FUNCTION EXTENDED py_plus").await,
            vec![
                function,
                class,
                "Usage: N/A.",
                "Extended Usage:\n    No example/argument for py_plus.\n",
            ],
            "{profile:?}"
        );
    }
}

/// Allows everything but, once revoked, `USAGE` on `System("udf")`: the right to run client code.
#[derive(Debug, Default)]
struct Revocable(std::sync::atomic::AtomicBool);

impl Revocable {
    fn revoke(&self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn revoked(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl krishiv_session::AccessPolicy for Revocable {
    fn version(&self) -> krishiv_session::PolicyVersion {
        krishiv_session::PolicyVersion(u64::from(self.revoked()))
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        securable: &'a krishiv_session::Securable,
        privilege: krishiv_session::Privilege,
    ) -> krishiv_session::BoxFuture<
        'a,
        Result<krishiv_session::AccessDecision, krishiv_common::error::KrishivError>,
    > {
        let client_code = *securable == krishiv_session::Securable::System("udf".to_owned())
            && privilege == krishiv_session::Privilege::Usage;
        let decision = if client_code && self.revoked() {
            krishiv_session::AccessDecision::Deny {
                reason: "revoked".to_owned(),
            }
        } else {
            krishiv_session::AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A session with the fake runtime, and the policy that can take the right to run client code away.
fn revocable() -> (Session, Arc<Revocable>, Arc<Mutex<Seen>>) {
    let policy = Arc::new(Revocable::default());
    let session = Session::builder()
        .access_policy(Arc::clone(&policy) as Arc<dyn krishiv_session::AccessPolicy>)
        .build()
        .unwrap();
    let seen = Arc::new(Mutex::new(Seen::default()));
    session.set_python_udf_runtime(Arc::new(PlusOne {
        seen: Arc::clone(&seen),
        fail_on: None,
    }));
    (session, policy, seen)
}

#[tokio::test]
async fn a_registered_function_needs_the_right_to_run_client_code_at_each_query() {
    let (s, policy, seen) = revocable();
    s.register_python_udf(plus_one_def("py_plus"));
    let sql = "SELECT py_plus(id) FROM range(3) ORDER BY 1";
    assert_eq!(longs(&s, sql).await, [Some(1), Some(2), Some(3)]);
    let used = s.analyze(sql).await.unwrap().info.securables;
    assert!(used.iter().any(|used| {
        used.securable == krishiv_session::Securable::System("udf".to_owned())
            && used.privilege == krishiv_session::Privilege::Usage
    }));
    let calls = seen.lock().unwrap().calls.len();
    policy.revoke();
    let e = s.sql(sql).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivInsufficientPermissions);
    assert_eq!(seen.lock().unwrap().calls.len(), calls);
    // A query without client code goes on.
    assert_eq!(longs(&s, "SELECT max(id) FROM range(3)").await, [Some(2)]);
}

/// A stateful function that gives no rows, and a count of its calls.
#[cfg(feature = "streaming")]
mod silent {
    use std::any::Any;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;
    use krishiv_common::error::KrishivError;
    use krishiv_exec::python_eval::{PreparedUdf, UdfCallSpec, UdfRuntime};
    use krishiv_exec::python_relation::RelationCallSpec;
    use krishiv_stream::stateful::{
        Call, CallStep, KeyedStateServer, ProcessorCaller, ProcessorSpec, SharedCallerFactory,
    };

    #[derive(Debug, Default)]
    pub(super) struct Silent(pub(super) Arc<AtomicUsize>);

    impl UdfRuntime for Silent {
        fn prepare(&self, _: &UdfCallSpec) -> krishiv_exec::Result<Arc<dyn PreparedUdf>> {
            unreachable!("the query calls no scalar function")
        }

        fn stream_callers(
            &self,
            _: &RelationCallSpec,
            _: bool,
        ) -> krishiv_exec::Result<Box<dyn Any + Send + Sync>> {
            let calls = Arc::clone(&self.0);
            let caller = move || {
                let calls = Arc::clone(&calls);
                Ok::<_, KrishivError>(Box::new(Caller(calls)) as Box<dyn ProcessorCaller>)
            };
            let callers: SharedCallerFactory = Arc::new(caller);
            Ok(Box::new(callers))
        }
    }

    struct Caller(Arc<AtomicUsize>);

    impl ProcessorCaller for Caller {
        fn open<'a>(
            &'a mut self,
            _: &'a ProcessorSpec,
            _: &'a mut KeyedStateServer,
        ) -> BoxFuture<'a, Result<(), KrishivError>> {
            Box::pin(async { Ok(()) })
        }

        fn start(&mut self, _: Call) -> Result<(), KrishivError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn step<'a>(
            &'a mut self,
            _: &'a mut KeyedStateServer,
        ) -> BoxFuture<'a, Result<CallStep, KrishivError>> {
            Box::pin(async { Ok(CallStep::Done) })
        }
    }
}

/// A running query of a stateful function asks for the right again between its epochs; a new one does not start.
#[cfg(feature = "streaming")]
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_with_a_function_ends_once_the_right_is_revoked() {
    use std::sync::atomic::Ordering;
    let (s, policy, _) = revocable();
    let runtime = silent::Silent::default();
    let calls = Arc::clone(&runtime.0);
    s.set_python_udf_runtime(Arc::new(runtime));
    let ticks = s
        .read_stream()
        .format("rate-micro-batch")
        .option("rowsPerBatch", "5")
        .load()
        .unwrap();
    let out = krishiv_types::StructField::new("v", DataType::Long, true);
    let counts = PythonUdfDef {
        eval_type: PythonEvalType::TransformWithStateRow,
        return_type: DataType::Struct(krishiv_types::StructType::new(vec![out])),
        ..plus_one_def("counts")
    };
    let start = async |name: &str| {
        ticks
            .group_by([ticks.col("value")])
            .transform_with_state_in_python(&counts, 1, "Update", "ProcessingTime", None)
            .unwrap()
            .write_stream()
            .format("memory")
            .query_name(name)
            .output_mode("update")
            .start()
            .await
    };
    let query = start("counts").await.unwrap();
    let wait = std::time::Duration::from_secs(60);
    let deadline = std::time::Instant::now() + wait;
    while calls.load(Ordering::SeqCst) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "{:?}",
            query.exception()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(query.is_active(), "{:?}", query.exception());
    policy.revoke();
    let e = query.await_termination_timeout(wait).await.unwrap_err();
    assert!(
        e.to_string()
            .contains("lacks the USAGE privilege on system `udf`"),
        "{e}"
    );
    let e = start("again").await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivInsufficientPermissions);
}
