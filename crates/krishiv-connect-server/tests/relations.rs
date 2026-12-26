// SPDX-License-Identifier: Apache-2.0
//! The relation arms of PR-13 (Sample, Deduplicate, Hint, RepartitionByExpression, Unpivot) run
//! through `ExecutePlan` end to end, with the rows a stock Spark client expects (P3-T012).
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::execute_plan_response::ResponseType;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::{ConnectServer, ConnectServerConfig, SessionLimits, SessionManager};
use krishiv_session::Session;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Channel;

const SESSION: &str = "5c1f6a52-0b6e-4a39-8d3a-7f6f1b0e2a11";
const VALUES: &str = "SELECT * FROM VALUES (1, 10, 100), (1, 10, 100), (2, 20, CAST(NULL AS INT)) \
                      AS t(id, a, b)";

struct Running {
    channel: Channel,
    _stop: oneshot::Sender<()>,
}

async fn start() -> Running {
    start_with(None).await
}

async fn start_with(conf: Option<(&'static str, &'static str)>) -> Running {
    let factory =
        move |_: &krishiv_session::auth::Authenticated, _: krishiv_session::Transport, _| {
            let s = Session::new()?;
            if let Some((k, v)) = conf {
                s.conf().set(k, v)?;
            }
            Ok(s)
        };
    let manager = Arc::new(SessionManager::new(
        Box::new(factory),
        SessionLimits::default(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(manager, ConnectServerConfig::default());
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(server.serve(listener, async {
        let _ = stopped.await;
    }));
    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    Running {
        channel,
        _stop: stop,
    }
}

fn relation(rel: RelType) -> pb::Relation {
    pb::Relation {
        common: None,
        rel_type: Some(rel),
    }
}

fn source() -> pb::Relation {
    relation(RelType::Sql(pb::Sql {
        query: VALUES.to_owned(),
        ..Default::default()
    }))
}

fn attr(name: &str) -> pb::Expression {
    pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::UnresolvedAttribute(
            pb::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                plan_id: None,
                is_metadata_column: None,
            },
        )),
    }
}

/// Runs `plan` and returns its rows as text, `NULL` for a null, sorted.
async fn run(run: &Running, rel: pb::Relation) -> Result<Vec<Vec<String>>, tonic::Status> {
    execute(run, OpType::Root(Box::new(rel))).await
}

/// `run` for a relation or a command.
async fn execute(run: &Running, op: OpType) -> Result<Vec<Vec<String>>, tonic::Status> {
    let mut out = Vec::new();
    for b in execute_batches(run, op).await? {
        out.extend(text_rows(&b));
    }
    out.sort();
    Ok(out)
}

/// Runs `plan` and returns its batches.
async fn run_batches(run: &Running, rel: pb::Relation) -> Result<Vec<RecordBatch>, tonic::Status> {
    execute_batches(run, OpType::Root(Box::new(rel))).await
}

/// `run_batches` for a relation or a command.
async fn execute_batches(run: &Running, op: OpType) -> Result<Vec<RecordBatch>, tonic::Status> {
    let request = pb::ExecutePlanRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext {
            user_id: "someone".to_owned(),
            ..Default::default()
        }),
        plan: Some(pb::Plan { op_type: Some(op) }),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let mut stream = grpc
        .server_streaming(
            tonic::Request::new(request),
            "/spark.connect.SparkConnectService/ExecutePlan"
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await?
        .into_inner();
    let mut out = Vec::new();
    while let Some(response) = stream.message().await? {
        if let Some(ResponseType::ArrowBatch(batch)) = response.response_type {
            out.extend(read_ipc(&batch.data));
        }
    }
    Ok(out)
}

fn read_ipc(data: &[u8]) -> Vec<RecordBatch> {
    arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(data.to_vec()), None)
        .expect("ipc")
        .collect::<Result<Vec<_>, _>>()
        .expect("batches")
}

fn text_rows(batch: &RecordBatch) -> Vec<Vec<String>> {
    (0..batch.num_rows())
        .map(|row| {
            batch
                .columns()
                .iter()
                .map(|c| {
                    if c.is_null(row) {
                        "NULL".to_owned()
                    } else {
                        match c.data_type() {
                            DataType::Int32 => c.as_primitive::<Int32Type>().value(row).to_string(),
                            DataType::Int64 => c.as_primitive::<Int64Type>().value(row).to_string(),
                            DataType::Float64 => c
                                .as_primitive::<arrow_array::types::Float64Type>()
                                .value(row)
                                .to_string(),
                            DataType::Utf8 => c.as_string::<i32>().value(row).to_owned(),
                            other => format!("<{other}>"),
                        }
                    }
                })
                .collect()
        })
        .collect()
}

fn strings(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|s| (*s).to_owned()).collect())
        .collect()
}

fn error_class(status: &tonic::Status) -> String {
    // The class is the bracketed prefix of the message, as Spark's clients read it.
    let message = status.message();
    message
        .strip_prefix('[')
        .and_then(|m| m.split_once(']'))
        .map(|(class, _)| class.to_owned())
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deduplicate_over_all_columns_drops_repeated_rows() {
    let server = start().await;
    let dedup = relation(RelType::Deduplicate(Box::new(pb::Deduplicate {
        input: Some(Box::new(source())),
        column_names: vec![],
        all_columns_as_keys: Some(true),
        within_watermark: None,
    })));
    assert_eq!(
        run(&server, dedup).await.expect("runs"),
        strings(&[&["1", "10", "100"], &["2", "20", "NULL"]])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deduplicate_over_a_subset_keeps_one_row_per_key_in_the_input_order() {
    let server = start().await;
    let dedup = relation(RelType::Deduplicate(Box::new(pb::Deduplicate {
        input: Some(Box::new(source())),
        column_names: vec!["id".to_owned()],
        all_columns_as_keys: None,
        within_watermark: None,
    })));
    let mut rows = run(&server, dedup).await.expect("runs");
    rows.sort();
    assert_eq!(rows, strings(&[&["1", "10", "100"], &["2", "20", "NULL"]]));
    let unknown = relation(RelType::Deduplicate(Box::new(pb::Deduplicate {
        input: Some(Box::new(source())),
        column_names: vec!["nope".to_owned()],
        all_columns_as_keys: None,
        within_watermark: None,
    })));
    let status = run(&server, unknown).await.expect_err("refused");
    assert_eq!(error_class(&status), "UNRESOLVED_COLUMN_AMONG_FIELD_NAMES");
}

fn twin() -> pb::Relation {
    relation(RelType::Sql(pb::Sql {
        query: "SELECT v, id, id2 AS id FROM VALUES (1, 'x', 10), (2, 'x', 20) AS t(id, v, id2)"
            .to_owned(),
        ..Default::default()
    }))
}

fn dedup_twin(keys: &[&str]) -> pb::Relation {
    relation(RelType::Deduplicate(Box::new(pb::Deduplicate {
        input: Some(Box::new(twin())),
        column_names: keys.iter().map(|k| (*k).to_owned()).collect(),
        all_columns_as_keys: None,
        within_watermark: None,
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deduplicate_over_a_subset_keeps_duplicate_named_columns() {
    let server = start().await;
    // Both rows share `v`, so one is kept; which one is not defined, so check its shape.
    let rows = run(&server, dedup_twin(&["v"])).await.expect("runs");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], "x");
    assert!(
        [["1", "10"], ["2", "20"]].contains(&[rows[0][1].as_str(), rows[0][2].as_str()]),
        "{rows:?}"
    );
}

/// A subset name that matches two columns keys on both (Spark's `ResolveDeduplicate` filters
/// by name rather than finding one).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subset_name_matching_two_columns_keys_on_both() {
    let server = start().await;
    let mut rows = run(&server, dedup_twin(&["id"])).await.expect("runs");
    rows.sort();
    assert_eq!(rows, strings(&[&["x", "1", "10"], &["x", "2", "20"]]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deduplicate_without_keys_is_a_spark_error_class() {
    let server = start().await;
    let dedup = relation(RelType::Deduplicate(Box::new(pb::Deduplicate {
        input: Some(Box::new(source())),
        column_names: vec![],
        all_columns_as_keys: None,
        within_watermark: None,
    })));
    let status = run(&server, dedup).await.expect_err("refused");
    assert_eq!(
        error_class(&status),
        "CONNECT_INVALID_PLAN.DEDUPLICATE_REQUIRES_COLUMNS_OR_ALL"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hint_leaves_the_rows_alone() {
    let server = start().await;
    let hint = relation(RelType::Hint(Box::new(pb::Hint {
        input: Some(Box::new(source())),
        name: "broadcast".to_owned(),
        parameters: vec![],
    })));
    assert_eq!(
        run(&server, hint).await.expect("runs"),
        strings(&[
            &["1", "10", "100"],
            &["1", "10", "100"],
            &["2", "20", "NULL"]
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repartition_by_expression_keeps_every_row() {
    let server = start().await;
    let repartition = relation(RelType::RepartitionByExpression(Box::new(
        pb::RepartitionByExpression {
            input: Some(Box::new(source())),
            partition_exprs: vec![attr("id")],
            num_partitions: None,
        },
    )));
    assert_eq!(
        run(&server, repartition).await.expect("runs"),
        strings(&[
            &["1", "10", "100"],
            &["1", "10", "100"],
            &["2", "20", "NULL"]
        ])
    );
}

fn sample(lower: f64, upper: f64) -> pb::Relation {
    relation(RelType::Sample(Box::new(pb::Sample {
        input: Some(Box::new(source())),
        lower_bound: lower,
        upper_bound: upper,
        with_replacement: Some(false),
        seed: Some(7),
        deterministic_order: false,
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sample_of_everything_or_nothing_is_exact() {
    let server = start().await;
    assert_eq!(
        run(&server, sample(0.0, 1.0)).await.expect("runs"),
        strings(&[
            &["1", "10", "100"],
            &["1", "10", "100"],
            &["2", "20", "NULL"]
        ])
    );
    assert!(
        run(&server, sample(0.0, 0.0))
            .await
            .expect("runs")
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sample_fraction_above_one_is_refused() {
    let server = start().await;
    let status = run(&server, sample(0.0, 1.5)).await.expect_err("refused");
    assert!(
        status
            .message()
            .contains("requirement failed: Sampling fraction (1.5) must be on interval [0, 1] without replacement"),
        "{}",
        status.message()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seeded_sample_repeats() {
    let server = start().await;
    let first = run(&server, sample(0.0, 0.5)).await.expect("runs");
    let second = run(&server, sample(0.0, 0.5)).await.expect("runs");
    assert_eq!(first, second);
    // Bernoulli keeps a sub-multiset of the input rows, each at most as often as it occurs.
    let all = ["1|10|100", "1|10|100", "2|20|NULL"];
    for row in first.iter().map(|r| r.join("|")) {
        let kept = first.iter().filter(|r| r.join("|") == row).count();
        let present = all.iter().filter(|a| **a == row).count();
        assert!((1..=present).contains(&kept), "{row}: {first:?}");
    }
}

fn unpivot(values: Option<Vec<pb::Expression>>) -> pb::Relation {
    relation(RelType::Unpivot(Box::new(pb::Unpivot {
        input: Some(Box::new(source())),
        ids: vec![attr("id")],
        values: values.map(|values| pb::unpivot::Values { values }),
        variable_column_name: "k".to_owned(),
        value_column_name: "v".to_owned(),
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpivot_makes_one_row_per_value_column_and_keeps_nulls() {
    let server = start().await;
    let got = run(&server, unpivot(Some(vec![attr("a"), attr("b")])))
        .await
        .expect("runs");
    assert_eq!(
        got,
        strings(&[
            &["1", "a", "10"],
            &["1", "a", "10"],
            &["1", "b", "100"],
            &["1", "b", "100"],
            &["2", "a", "20"],
            &["2", "b", "NULL"],
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unpivot_value_that_is_an_id_is_refused_not_misprojected() {
    let server = start().await;
    let status = run(&server, unpivot(Some(vec![attr("id"), attr("b")])))
        .await
        .expect_err("refused");
    assert_eq!(error_class(&status), "KRISHIV_UNSUPPORTED_FEATURE");
}

// ---- na.fill / na.drop / na.replace / stat.cov / stat.corr / stat.sampleBy, run end to end ----
// Expected rows follow Spark's `DataFrameNaFunctions` / `StatFunctions` (v4.2.0 / v4.3.0 sources) and
// the quoted Spark 4.0 run: `(1,2),(NULL,3),(3,7),(4,NULL)` gives cov -1/3.

fn sql(query: &str) -> pb::Relation {
    relation(RelType::Sql(pb::Sql {
        query: query.to_owned(),
        ..Default::default()
    }))
}

fn lit(kind: pb::expression::literal::LiteralType) -> pb::expression::Literal {
    pb::expression::Literal {
        literal_type: Some(kind),
        data_type: None,
    }
}

fn long(v: i64) -> pb::expression::Literal {
    lit(pb::expression::literal::LiteralType::Long(v))
}

fn double(v: f64) -> pb::expression::Literal {
    lit(pb::expression::literal::LiteralType::Double(v))
}

fn text(v: &str) -> pb::expression::Literal {
    lit(pb::expression::literal::LiteralType::String(v.to_owned()))
}

const MIXED: &str = "SELECT * FROM VALUES (CAST(NULL AS STRING), CAST(NULL AS INT), CAST(NULL AS DOUBLE)), \
                     ('a', 5, CAST('NaN' AS DOUBLE)) AS t(name, age, score)";
const PAIRS: &str = "SELECT * FROM VALUES (CAST(1 AS DOUBLE), CAST(2 AS DOUBLE)), (CAST(NULL AS DOUBLE), CAST(3 AS DOUBLE)), \
                     (CAST(3 AS DOUBLE), CAST(7 AS DOUBLE)), (CAST(4 AS DOUBLE), CAST(NULL AS DOUBLE)) AS t(x, y)";

fn fill(query: &str, cols: &[&str], values: Vec<pb::expression::Literal>) -> pb::Relation {
    relation(RelType::FillNa(Box::new(pb::NaFill {
        input: Some(Box::new(sql(query))),
        cols: cols.iter().map(|c| (*c).to_owned()).collect(),
        values,
    })))
}

fn drop_na(cols: &[&str], min: Option<i32>) -> pb::Relation {
    relation(RelType::DropNa(Box::new(pb::NaDrop {
        input: Some(Box::new(sql(MIXED))),
        cols: cols.iter().map(|c| (*c).to_owned()).collect(),
        min_non_nulls: min,
    })))
}

fn replace(
    query: &str,
    cols: &[&str],
    pairs: Vec<(pb::expression::Literal, pb::expression::Literal)>,
) -> pb::Relation {
    relation(RelType::Replace(Box::new(pb::NaReplace {
        input: Some(Box::new(sql(query))),
        cols: cols.iter().map(|c| (*c).to_owned()).collect(),
        replacements: pairs
            .into_iter()
            .map(|(old, new)| pb::na_replace::Replacement {
                old_value: Some(old),
                new_value: Some(new),
            })
            .collect(),
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn na_fill_one_value_fills_the_numeric_columns_and_nan() {
    let server = start().await;
    // fill(0L): INT and DOUBLE columns, NaN included; the string column is left alone.
    let rows = run(&server, fill(MIXED, &[], vec![long(0)]))
        .await
        .expect("runs");
    assert_eq!(rows, strings(&[&["NULL", "0", "0"], &["a", "5", "0"]]));
    // fill("x"): only the string column.
    let rows = run(&server, fill(MIXED, &[], vec![text("x")]))
        .await
        .expect("runs");
    assert_eq!(rows, strings(&[&["a", "5", "NaN"], &["x", "NULL", "NULL"]]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn na_fill_per_column_values_cast_to_each_columns_type() {
    let server = start().await;
    // fillMap {"name": 0, "age": "5"}: "0" in the string column, 5 in the INT column, `score` untouched.
    let rows = run(
        &server,
        fill(MIXED, &["name", "age"], vec![long(0), text("5")]),
    )
    .await
    .expect("runs");
    assert_eq!(rows, strings(&[&["0", "5", "NULL"], &["a", "5", "NaN"]]));
    // A column named twice takes the last value (Spark builds a Map).
    let rows = run(
        &server,
        fill(MIXED, &["age", "age"], vec![long(1), long(2)]),
    )
    .await
    .expect("runs");
    assert_eq!(rows, strings(&[&["NULL", "2", "NULL"], &["a", "5", "NaN"]]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn na_fill_resolves_the_named_columns() {
    let server = start().await;
    let status = run(&server, fill(MIXED, &["agee"], vec![long(0)]))
        .await
        .expect_err("unknown column");
    assert_eq!(error_class(&status), "UNRESOLVED_COLUMN.WITH_SUGGESTION");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn na_drop_counts_values_that_are_neither_null_nor_nan() {
    let server = start().await;
    // any: the first row has NULLs, the second a NaN in `score`.
    assert!(
        run(&server, drop_na(&[], None))
            .await
            .expect("runs")
            .is_empty()
    );
    // A subset leaves NaN out of it.
    assert_eq!(
        run(&server, drop_na(&["name", "age"], None))
            .await
            .expect("runs"),
        strings(&[&["a", "5", "NaN"]])
    );
    // thresh 2 over all three columns: the NaN row has two non-null values.
    assert_eq!(
        run(&server, drop_na(&[], Some(2))).await.expect("runs"),
        strings(&[&["a", "5", "NaN"]])
    );
    // thresh 0 keeps every row; a threshold above the subset size keeps none.
    assert_eq!(
        run(&server, drop_na(&[], Some(0)))
            .await
            .expect("runs")
            .len(),
        2
    );
    assert!(
        run(&server, drop_na(&["name"], Some(2)))
            .await
            .expect("runs")
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn na_replace_compares_the_key_as_written() {
    let server = start().await;
    const NUMBERS: &str =
        "SELECT * FROM VALUES (1, 'a'), (2, 'b'), (3, CAST(NULL AS STRING)) AS t(n, s)";
    // 1.5 never equals the INT 1: nothing changes (it used to become 1 and match).
    let rows = run(
        &server,
        replace(NUMBERS, &[], vec![(double(1.5), double(9.0))]),
    )
    .await
    .expect("runs");
    assert_eq!(rows, strings(&[&["1", "a"], &["2", "b"], &["3", "NULL"]]));
    // 1.0 = 1: the INT column gets 9.
    let rows = run(
        &server,
        replace(NUMBERS, &["n"], vec![(double(1.0), double(9.0))]),
    )
    .await
    .expect("runs");
    assert_eq!(rows, strings(&[&["2", "b"], &["3", "NULL"], &["9", "a"]]));
    // A string key reaches the string column only; a repeated key keeps its last pair.
    let rows = run(
        &server,
        replace(
            NUMBERS,
            &[],
            vec![(text("a"), text("y")), (text("a"), text("z"))],
        ),
    )
    .await
    .expect("runs");
    assert_eq!(rows, strings(&[&["1", "z"], &["2", "b"], &["3", "NULL"]]));
    // No pairs still resolves the named columns.
    let status = run(&server, replace(NUMBERS, &["nope"], vec![]))
        .await
        .expect_err("unknown column");
    assert_eq!(error_class(&status), "UNRESOLVED_COLUMN.WITH_SUGGESTION");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn na_replace_matches_a_nan_key() {
    let server = start().await;
    let rows = run(
        &server,
        replace(MIXED, &["score"], vec![(double(f64::NAN), double(0.0))]),
    )
    .await
    .expect("runs");
    assert_eq!(
        rows,
        strings(&[&["NULL", "NULL", "NULL"], &["a", "5", "0"]])
    );
}

fn stat(rel: RelType) -> pb::Relation {
    relation(rel)
}

fn number(rows: &[Vec<String>]) -> f64 {
    assert_eq!(rows.len(), 1, "one row: {rows:?}");
    rows[0][0].parse().expect("a number")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cov_and_corr_read_null_as_zero() {
    let server = start().await;
    let cov = stat(RelType::Cov(Box::new(pb::StatCov {
        input: Some(Box::new(sql(PAIRS))),
        col1: "x".to_owned(),
        col2: "y".to_owned(),
    })));
    // The quoted Spark 4.0 run: -1/3.
    let got = number(&run(&server, cov).await.expect("runs"));
    assert!((got - (-1.0 / 3.0)).abs() < 1e-12, "{got}");
    let corr = stat(RelType::Corr(Box::new(pb::StatCorr {
        input: Some(Box::new(sql(PAIRS))),
        col1: "x".to_owned(),
        col2: "y".to_owned(),
        method: None,
    })));
    // sxy = -1, sxx = 10, syy = 26 over the zero-filled columns.
    let got = number(&run(&server, corr).await.expect("runs"));
    assert!((got - (-1.0 / 260.0_f64.sqrt())).abs() < 1e-12, "{got}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cov_and_corr_below_two_rows_are_zero_and_nan() {
    let server = start().await;
    for query in [
        "SELECT * FROM VALUES (CAST(1 AS DOUBLE), CAST(2 AS DOUBLE)) AS t(x, y)",
        "SELECT * FROM VALUES (CAST(1 AS DOUBLE), CAST(2 AS DOUBLE)) AS t(x, y) WHERE x > 5",
    ] {
        let cov = stat(RelType::Cov(Box::new(pb::StatCov {
            input: Some(Box::new(sql(query))),
            col1: "x".to_owned(),
            col2: "y".to_owned(),
        })));
        assert_eq!(run(&server, cov).await.expect("runs"), strings(&[&["0"]]));
        let corr = stat(RelType::Corr(Box::new(pb::StatCorr {
            input: Some(Box::new(sql(query))),
            col1: "x".to_owned(),
            col2: "y".to_owned(),
            method: None,
        })));
        assert_eq!(
            run(&server, corr).await.expect("runs"),
            strings(&[&["NaN"]])
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cov_of_a_column_that_is_not_a_number_is_an_error_not_zero() {
    let server = start().await;
    let cov = stat(RelType::Cov(Box::new(pb::StatCov {
        input: Some(Box::new(sql(
            "SELECT * FROM VALUES ('abc', 1.0D), ('def', 2.0D) AS t(x, y)",
        ))),
        col1: "x".to_owned(),
        col2: "y".to_owned(),
    })));
    let status = run(&server, cov).await.expect_err("not a number");
    assert_eq!(error_class(&status), "CAST_INVALID_INPUT");
}

fn sample_by(fractions: Vec<(pb::expression::Literal, f64)>) -> pb::Relation {
    relation(RelType::SampleBy(Box::new(pb::StatSampleBy {
        input: Some(Box::new(sql(
            "SELECT * FROM VALUES (1, 'a'), (1, 'b'), (2, 'c'), (CAST(NULL AS INT), 'd') AS t(k, v)",
        ))),
        col: Some(attr("k")),
        fractions: fractions
            .into_iter()
            .map(|(stratum, fraction)| pb::stat_sample_by::Fraction {
                stratum: Some(stratum),
                fraction,
            })
            .collect(),
        seed: Some(7),
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sample_by_with_fractions_zero_and_one_is_deterministic() {
    let server = start().await;
    // Stratum 1 whole, stratum 2 none; the NULL stratum and unlisted strata get 0.0.
    let rows = run(&server, sample_by(vec![(long(1), 1.0), (long(2), 0.0)]))
        .await
        .expect("runs");
    assert_eq!(rows, strings(&[&["1", "a"], &["1", "b"]]));
    // A stratum listed twice keeps its last fraction.
    let rows = run(&server, sample_by(vec![(long(1), 0.0), (long(1), 1.0)]))
        .await
        .expect("runs");
    assert_eq!(rows, strings(&[&["1", "a"], &["1", "b"]]));
}

fn null_of_long() -> pb::expression::Literal {
    lit(pb::expression::literal::LiteralType::Null(pb::DataType {
        kind: Some(pb::data_type::Kind::Long(pb::data_type::Long::default())),
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn na_replace_compares_and_converts_numbers_as_doubles() {
    let server = start().await;
    const BIG: &str =
        "SELECT * FROM VALUES (CAST(9007199254740993 AS BIGINT)), (CAST(5 AS BIGINT)) AS t(n)";
    // (a) Spark compares double(col) = 9.007199254740992E15, true for 2^53 + 1: the row becomes 0.
    let rows = run(
        &server,
        replace(BIG, &[], vec![(long(9_007_199_254_740_992), long(0))]),
    )
    .await
    .expect("runs");
    assert_eq!(rows, strings(&[&["0"], &["5"]]));
    // (c) The new value goes through a double: 2^53 + 1 is stored as 2^53.
    let rows = run(
        &server,
        replace(BIG, &[], vec![(long(5), long(9_007_199_254_740_993))]),
    )
    .await
    .expect("runs");
    assert_eq!(
        rows,
        strings(&[&["9007199254740992"], &["9007199254740993"]])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn na_replace_with_a_null_new_value_writes_null() {
    let server = start().await;
    const NUMBERS: &str = "SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(n, s)";
    let rows = run(
        &server,
        replace(NUMBERS, &["n"], vec![(long(1), null_of_long())]),
    )
    .await
    .expect("runs");
    assert_eq!(rows, strings(&[&["2", "b"], &["NULL", "a"]]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn na_drop_how_all_keeps_a_row_with_any_value() {
    let server = start().await;
    const ROWS: &str = "SELECT * FROM VALUES (CAST(NULL AS STRING), CAST(NULL AS INT)), \
                        (CAST(NULL AS STRING), 3), ('a', 5) AS t(name, age)";
    // `how="all"` is min_non_nulls = 1.
    let drop = relation(RelType::DropNa(Box::new(pb::NaDrop {
        input: Some(Box::new(sql(ROWS))),
        cols: vec![],
        min_non_nulls: Some(1),
    })));
    assert_eq!(
        run(&server, drop).await.expect("runs"),
        strings(&[&["NULL", "3"], &["a", "5"]])
    );
}

fn project(input: pb::Relation, expressions: Vec<pb::Expression>) -> pb::Relation {
    relation(RelType::Project(Box::new(pb::Project {
        input: Some(Box::new(input)),
        expressions,
    })))
}

/// `left + right AS name`.
fn plus(left: &str, right: i32, name: &str) -> pb::Expression {
    use pb::expression::{Alias, ExprType, Literal, UnresolvedFunction, literal::LiteralType};
    let literal = pb::Expression {
        common: None,
        expr_type: Some(ExprType::Literal(Literal {
            literal_type: Some(LiteralType::Integer(right)),
            data_type: None,
        })),
    };
    let call = pb::Expression {
        common: None,
        expr_type: Some(ExprType::UnresolvedFunction(UnresolvedFunction {
            function_name: "+".to_owned(),
            arguments: vec![attr(left), literal],
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
        })),
    };
    pb::Expression {
        common: None,
        expr_type: Some(ExprType::Alias(Box::new(Alias {
            expr: Some(Box::new(call)),
            name: vec![name.to_owned()],
            metadata: None,
        }))),
    }
}

fn zip(left: pb::Relation, right: pb::Relation) -> pb::Relation {
    relation(RelType::Zip(Box::new(pb::Zip {
        left: Some(Box::new(left)),
        right: Some(Box::new(right)),
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_puts_the_columns_of_two_projections_of_one_source_side_by_side() {
    let server = start().await;
    let left = project(source(), vec![attr("id"), plus("a", 1, "a1")]);
    let right = project(source(), vec![attr("b"), plus("a", 2, "a2")]);
    assert_eq!(
        run(&server, zip(left, right)).await.expect("runs"),
        strings(&[
            &["1", "11", "100", "12"],
            &["1", "11", "100", "12"],
            &["2", "21", "NULL", "22"],
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_of_a_source_with_a_projection_of_it_keeps_both_sets_of_columns() {
    let server = start().await;
    let right = project(source(), vec![plus("id", 100, "big")]);
    assert_eq!(
        run(&server, zip(source(), right)).await.expect("runs"),
        strings(&[
            &["1", "10", "100", "101"],
            &["1", "10", "100", "101"],
            &["2", "20", "NULL", "102"],
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_of_different_sources_is_not_mergeable() {
    let server = start().await;
    let other = relation(RelType::Sql(pb::Sql {
        query: "SELECT 1 AS x".to_owned(),
        ..Default::default()
    }));
    let status = run(&server, zip(source(), other))
        .await
        .expect_err("refused");
    assert_eq!(error_class(&status), "ZIP_PLANS_NOT_MERGEABLE");
}

/// `rel` under the plan id `id`.
fn with_plan_id(id: i64, mut rel: pb::Relation) -> pb::Relation {
    rel.common = Some(pb::RelationCommon {
        plan_id: Some(id),
        ..Default::default()
    });
    rel
}

/// `to_json(df.metadataColumn(name))` of the DataFrame with plan id `id`: a field of the struct would need
/// `unresolved_extract_value`, which is not translated yet.
fn metadata_json(id: i64, name: &str) -> pb::Expression {
    let column = pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::UnresolvedAttribute(
            pb::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                plan_id: Some(id),
                is_metadata_column: Some(true),
            },
        )),
    };
    call("to_json", column, "m")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_metadata_column_is_found_by_plan_id_under_a_projection_that_dropped_it() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("t").to_str().expect("utf-8").to_owned();
    let writer = Session::new().expect("session");
    let rows = writer.sql("SELECT 1 AS id").await.expect("rows");
    rows.write().parquet(&path).await.expect("writes");

    let server = start().await;
    let files = with_plan_id(1, sql(&format!("SELECT * FROM parquet.`{path}`")));
    let ids = with_plan_id(2, project(files, vec![attr("id")]));
    let got = run(
        &server,
        project(ids.clone(), vec![metadata_json(1, "_metadata")]),
    )
    .await
    .expect("runs");
    assert_eq!(got.len(), 1);
    assert!(got[0][0].contains(".parquet"), "{got:?}");

    // A data column is not one.
    let status = run(&server, project(ids, vec![metadata_json(1, "id")]))
        .await
        .expect_err("refused");
    assert_eq!(error_class(&status), "CANNOT_RESOLVE_DATAFRAME_COLUMN");
}

fn call(function: &str, arg: pb::Expression, name: &str) -> pb::Expression {
    use pb::expression::{Alias, ExprType, UnresolvedFunction};
    let call = pb::Expression {
        common: None,
        expr_type: Some(ExprType::UnresolvedFunction(UnresolvedFunction {
            function_name: function.to_owned(),
            arguments: vec![arg],
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
        })),
    };
    pb::Expression {
        common: None,
        expr_type: Some(ExprType::Alias(Box::new(Alias {
            expr: Some(Box::new(call)),
            name: vec![name.to_owned()],
            metadata: None,
        }))),
    }
}

fn aggregate(
    input: pb::Relation,
    keys: Vec<pb::Expression>,
    aggs: Vec<pb::Expression>,
) -> pb::Relation {
    relation(RelType::Aggregate(Box::new(pb::Aggregate {
        input: Some(Box::new(input)),
        group_type: pb::aggregate::GroupType::Groupby as i32,
        grouping_expressions: keys,
        aggregate_expressions: aggs,
        pivot: None,
        grouping_sets: Vec::new(),
    })))
}

fn pivot_without_values() -> pb::Relation {
    pivot_without_values_over(source(), attr("a"))
}

fn pivot_without_values_over(input: pb::Relation, column: pb::Expression) -> pb::Relation {
    relation(RelType::Aggregate(Box::new(pb::Aggregate {
        input: Some(Box::new(input)),
        group_type: pb::aggregate::GroupType::Pivot as i32,
        grouping_expressions: vec![attr("id")],
        aggregate_expressions: vec![call("sum", attr("b"), "s")],
        pivot: Some(pb::aggregate::Pivot {
            col: Some(column),
            values: Vec::new(),
        }),
        grouping_sets: Vec::new(),
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pivot_without_values_takes_the_sorted_distinct_values_of_its_column() {
    let server = start().await;
    let got = run(&server, pivot_without_values()).await.expect("runs");
    // Spark: `collectPivotValues` gives 10, 20; the columns are named by the values.
    let batches = run_batches(&server, pivot_without_values())
        .await
        .expect("runs");
    let names: Vec<String> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["id", "10", "20"]);
    assert_eq!(
        got,
        strings(&[&["1", "200", "NULL"], &["2", "NULL", "NULL"]])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pivot_with_more_values_than_pivot_max_values_is_refused() {
    let server = start_with(Some(("spark.sql.pivotMaxValues", "1"))).await;
    let status = run(&server, pivot_without_values())
        .await
        .expect_err("refused");
    // A legacy class has no bracketed prefix; the message is Spark's `_LEGACY_ERROR_TEMP_1324`.
    assert!(
        status
            .message()
            .starts_with("The pivot column a has more than 1 distinct values"),
        "{status:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_too_many_values_error_prints_a_non_attribute_pivot_column_as_spark_sql() {
    let server = start_with(Some(("spark.sql.pivotMaxValues", "1"))).await;
    let lower = pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::UnresolvedFunction(
            pb::expression::UnresolvedFunction {
                function_name: "lower".to_owned(),
                arguments: vec![attr("a")],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
            },
        )),
    };
    let status = run(&server, pivot_without_values_over(source(), lower))
        .await
        .expect_err("refused");
    assert!(
        status
            .message()
            .starts_with("The pivot column lower(a) has more than 1 distinct values"),
        "{status:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pivot_without_values_over_a_binary_column_runs() {
    let server = start().await;
    // Spark 4.2: a binary value names its column by its cast to a string (`\u{1}`, `\u{2}`), and
    // sum(b) lands under the id's own value.
    let batches = run_batches(
        &server,
        pivot_without_values_over(binary_input(), attr("a")),
    )
    .await
    .expect("runs");
    let names: Vec<String> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["id", "\u{1}", "\u{2}"]);
    let got = run(
        &server,
        pivot_without_values_over(binary_input(), attr("a")),
    )
    .await
    .expect("runs");
    assert_eq!(got, strings(&[&["1", "5", "NULL"], &["2", "NULL", "6"]]));
}

fn binary_input() -> pb::Relation {
    relation(RelType::Sql(pb::Sql {
        query: "SELECT * FROM VALUES (1, X'01', 5), (2, X'02', 6) AS t(id, a, b)".to_owned(),
        ..Default::default()
    }))
}

fn renamed(input: pb::Relation, from: &str, to: &str) -> pb::Relation {
    relation(RelType::WithColumnsRenamed(Box::new(
        pb::WithColumnsRenamed {
            input: Some(Box::new(input)),
            rename_columns_map: [(from.to_owned(), to.to_owned())].into(),
            renames: Vec::new(),
        },
    )))
}

fn dropped(input: pb::Relation, column: &str) -> pb::Relation {
    relation(RelType::Drop(Box::new(pb::Drop {
        input: Some(Box::new(input)),
        columns: Vec::new(),
        column_names: vec![column.to_owned()],
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_sees_through_a_rename_and_a_drop_on_either_side() {
    let server = start().await;
    // DataFrameZipSuite "withColumnRenamed on both sides" and a drop against a select.
    let both = zip(renamed(source(), "id", "id1"), renamed(source(), "a", "a1"));
    assert_eq!(
        run(&server, both).await.expect("runs"),
        strings(&[
            &["1", "10", "100", "1", "10", "100"],
            &["1", "10", "100", "1", "10", "100"],
            &["2", "20", "NULL", "2", "20", "NULL"],
        ])
    );
    let drop_select = zip(dropped(source(), "b"), project(source(), vec![attr("a")]));
    assert_eq!(
        run(&server, drop_select).await.expect("runs"),
        strings(&[&["1", "10", "10"], &["1", "10", "10"], &["2", "20", "20"]])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_layers_a_chain_of_projections_and_keeps_a_shared_producer_once() {
    let server = start().await;
    // Several layers on one side: `a2` reads `a1`, which reads the base.
    let left = project(
        project(source(), vec![attr("id"), plus("a", 1, "a1")]),
        vec![plus("a1", 1, "a2")],
    );
    let right = project(source(), vec![plus("a", 5, "a5")]);
    assert_eq!(
        run(&server, zip(left, right)).await.expect("runs"),
        strings(&[&["12", "15"], &["12", "15"], &["22", "25"]])
    );
    // The same producer under two names is computed once and keeps both names' values.
    let x = project(source(), vec![plus("a", 1, "x")]);
    let y = project(source(), vec![plus("a", 1, "y")]);
    assert_eq!(
        run(&server, zip(x, y)).await.expect("runs"),
        strings(&[&["11", "11"], &["11", "11"], &["21", "21"]])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_refuses_an_aggregate_against_the_plan_it_aggregates() {
    let server = start().await;
    let maxima = || vec![call("max", attr("id"), "m"), call("max", attr("a"), "n")];
    let left = aggregate(source(), Vec::new(), maxima());
    let right = project(source(), vec![attr("id"), attr("a")]);
    let status = run(&server, zip(left, right)).await.expect_err("refused");
    assert_eq!(error_class(&status), "ZIP_PLANS_NOT_MERGEABLE");
    // Two aggregates over a grouped DataFrame: the outer one is not the grouped DataFrame itself.
    let grouped = || {
        aggregate(
            source(),
            vec![attr("id")],
            vec![call("sum", attr("a"), "s")],
        )
    };
    let outer = aggregate(
        grouped(),
        Vec::new(),
        vec![call("max", attr("id"), "id"), call("max", attr("s"), "s")],
    );
    let inner = project(grouped(), vec![attr("id"), attr("s")]);
    let status = run(&server, zip(outer, inner)).await.expect_err("refused");
    assert_eq!(error_class(&status), "ZIP_PLANS_NOT_MERGEABLE");
}

/// `rand() AS name`.
fn rand_as(name: &str) -> pb::Expression {
    use pb::expression::{Alias, ExprType, UnresolvedFunction};
    pb::Expression {
        common: None,
        expr_type: Some(ExprType::Alias(Box::new(Alias {
            expr: Some(Box::new(pb::Expression {
                common: None,
                expr_type: Some(ExprType::UnresolvedFunction(UnresolvedFunction {
                    function_name: "rand".to_owned(),
                    arguments: Vec::new(),
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                })),
            })),
            name: vec![name.to_owned()],
            metadata: None,
        }))),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_computes_a_shared_unseeded_producer_once() {
    let server = start().await;
    // `P = select(rand() AS r)`; `zip(P.select(r + r AS x), P)`: both sides share P's alias, so `x` reads
    // the one `r` the output carries.
    let shared = project(source(), vec![rand_as("r")]);
    let left = project(shared.clone(), vec![add_columns("r", "r", "x")]);
    let rows = run(&server, zip(left, shared)).await.expect("runs");
    assert_eq!(rows.len(), 3, "{rows:?}");
    for r in &rows {
        assert_eq!(r.len(), 2, "{r:?}");
        assert!(
            (cell_number(&r[0]) - 2.0 * cell_number(&r[1])).abs() < 1e-12,
            "{r:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_keeps_independent_nondeterministic_producers_apart() {
    let server = start().await;
    // Equal bodies, no shared parent: Spark gives each `rand()` its own seed, so `y` is not read from `x`.
    let left = project(source(), vec![rand_as("x")]);
    let right = project(source(), vec![rand_as("y")]);
    let rows = run(&server, zip(left, right)).await.expect("runs");
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|r| r[0] != r[1]), "{rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_of_a_zero_column_projection_keeps_the_other_side() {
    let server = start().await;
    let left = project(source(), Vec::new());
    let right = project(source(), vec![attr("id")]);
    assert_eq!(
        run(&server, zip(left, right)).await.expect("runs"),
        strings(&[&["1"], &["1"], &["2"]])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_keeps_a_reference_to_an_input_dataframe_resolvable() {
    let server = start().await;
    let with_id = |mut r: pb::Relation, id: i64| {
        r.common = Some(pb::RelationCommon {
            plan_id: Some(id),
            ..Default::default()
        });
        r
    };
    let left = with_id(project(source(), vec![attr("id"), attr("a")]), 7);
    let right = project(source(), vec![attr("b")]);
    let by_plan = pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::UnresolvedAttribute(
            pb::expression::UnresolvedAttribute {
                unparsed_identifier: "a".to_owned(),
                plan_id: Some(7),
                is_metadata_column: None,
            },
        )),
    };
    assert_eq!(
        run(&server, project(zip(left, right), vec![by_plan]))
            .await
            .expect("runs"),
        strings(&[&["10"], &["10"], &["20"]])
    );
}

/// `rand(seed) AS name`.
fn rand_seeded_as(name: &str, seed: i32) -> pb::Expression {
    use pb::expression::{Alias, ExprType, Literal, UnresolvedFunction, literal::LiteralType};
    pb::Expression {
        common: None,
        expr_type: Some(ExprType::Alias(Box::new(Alias {
            expr: Some(Box::new(pb::Expression {
                common: None,
                expr_type: Some(ExprType::UnresolvedFunction(UnresolvedFunction {
                    function_name: "rand".to_owned(),
                    arguments: vec![pb::Expression {
                        common: None,
                        expr_type: Some(ExprType::Literal(Literal {
                            literal_type: Some(LiteralType::Integer(seed)),
                            data_type: None,
                        })),
                    }],
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                })),
            })),
            name: vec![name.to_owned()],
            metadata: None,
        }))),
    }
}

/// `left + right AS name` over two columns.
fn add_columns(left: &str, right: &str, name: &str) -> pb::Expression {
    use pb::expression::{Alias, ExprType, UnresolvedFunction};
    pb::Expression {
        common: None,
        expr_type: Some(ExprType::Alias(Box::new(Alias {
            expr: Some(Box::new(pb::Expression {
                common: None,
                expr_type: Some(ExprType::UnresolvedFunction(UnresolvedFunction {
                    function_name: "+".to_owned(),
                    arguments: vec![attr(left), attr(right)],
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                })),
            })),
            name: vec![name.to_owned()],
            metadata: None,
        }))),
    }
}

fn cell_number(cell: &str) -> f64 {
    cell.parse().expect("a number")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_merges_one_seeded_producer_and_keeps_different_seeds_apart() {
    let server = start().await;
    // Different seeds are different producers.
    let rows = run(
        &server,
        zip(
            project(source(), vec![rand_seeded_as("x", 1)]),
            project(source(), vec![rand_seeded_as("y", 2)]),
        ),
    )
    .await
    .expect("runs");
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert!(rows.iter().all(|r| r[0] != r[1]), "{rows:?}");
    // The same seeded producer on both sides is computed once: `x = r + r` reads the merged `r`.
    let left = project(source(), vec![rand_seeded_as("r", 7)]);
    let right = project(
        project(source(), vec![rand_seeded_as("r", 7)]),
        vec![add_columns("r", "r", "x")],
    );
    let rows = run(&server, zip(left, right)).await.expect("runs");
    assert_eq!(rows.len(), 3);
    for r in &rows {
        assert!(
            (cell_number(&r[1]) - 2.0 * cell_number(&r[0])).abs() < 1e-12,
            "{r:?}"
        );
    }
    // A chain `withColumn("r", rand(7)).withColumn("x", r + r)` zipped with a plain select.
    let chain = project(
        project(source(), vec![attr("id"), rand_seeded_as("r", 7)]),
        vec![attr("r"), add_columns("r", "r", "x")],
    );
    let rows = run(&server, zip(chain, project(source(), vec![attr("id")])))
        .await
        .expect("runs");
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert!(rows.iter().all(|r| r.len() == 3), "{rows:?}");
    assert_eq!(
        rows.iter().map(|r| r[2].as_str()).collect::<Vec<_>>(),
        ["1", "1", "2"]
    );
    for r in &rows {
        assert!(
            (cell_number(&r[1]) - 2.0 * cell_number(&r[0])).abs() < 1e-12,
            "{r:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_resolves_a_right_reference_to_a_deduplicated_column_by_its_own_name() {
    let server = start().await;
    // `l` computes `a + 1` as `x` in an inner layer only; `r["y"]` is the same value under another name.
    let inner = project(source(), vec![attr("id"), plus("a", 1, "x")]);
    let left = project(inner, vec![attr("id")]);
    let mut right = project(source(), vec![plus("a", 1, "y")]);
    right.common = Some(pb::RelationCommon {
        plan_id: Some(9),
        ..Default::default()
    });
    let by_plan = pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::UnresolvedAttribute(
            pb::expression::UnresolvedAttribute {
                unparsed_identifier: "y".to_owned(),
                plan_id: Some(9),
                is_metadata_column: None,
            },
        )),
    };
    assert_eq!(
        run(&server, project(zip(left, right), vec![by_plan]))
            .await
            .expect("runs"),
        strings(&[&["11"], &["11"], &["21"]])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_merges_two_independent_range_inputs() {
    let server = start().await;
    let range = || {
        relation(RelType::Range(pb::Range {
            start: Some(0),
            end: 3,
            step: 1,
            num_partitions: None,
        }))
    };
    assert_eq!(
        run(&server, zip(range(), range())).await.expect("runs"),
        strings(&[&["0", "0"], &["1", "1"], &["2", "2"]])
    );
}

/// `F.transform(xs, lambda x_0: x_0 + 1)` over an input that also has a column named `x_0`: the
/// lambda variable shadows the column.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lambda_variable_shadows_an_input_column_of_the_same_name() {
    use pb::expression::{
        ExprType, LambdaFunction, UnresolvedFunction, UnresolvedNamedLambdaVariable,
    };
    let server = start().await;
    let input = relation(RelType::Sql(pb::Sql {
        query: "SELECT 1000 AS x_0, array(1, 2) AS xs".to_owned(),
        ..Default::default()
    }));
    let function = |name: &str, arguments: Vec<pb::Expression>| pb::Expression {
        common: None,
        expr_type: Some(ExprType::UnresolvedFunction(UnresolvedFunction {
            function_name: name.to_owned(),
            arguments,
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
        })),
    };
    let variable = pb::Expression {
        common: None,
        expr_type: Some(ExprType::UnresolvedNamedLambdaVariable(
            UnresolvedNamedLambdaVariable {
                name_parts: vec!["x_0".to_owned()],
            },
        )),
    };
    let one = pb::Expression {
        common: None,
        expr_type: Some(ExprType::Literal(pb::expression::Literal {
            literal_type: Some(pb::expression::literal::LiteralType::Integer(1)),
            data_type: None,
        })),
    };
    let lambda = pb::Expression {
        common: None,
        expr_type: Some(ExprType::LambdaFunction(Box::new(LambdaFunction {
            function: Some(Box::new(function("+", vec![variable, one]))),
            arguments: vec![UnresolvedNamedLambdaVariable {
                name_parts: vec!["x_0".to_owned()],
            }],
        }))),
    };
    let transformed = function("transform", vec![attr("xs"), lambda]);
    let alias = pb::Expression {
        common: None,
        expr_type: Some(ExprType::Alias(Box::new(pb::expression::Alias {
            expr: Some(Box::new(transformed)),
            name: vec!["ys".to_owned()],
            metadata: None,
        }))),
    };
    let project = relation(RelType::Project(Box::new(pb::Project {
        input: Some(Box::new(input)),
        expressions: vec![alias],
    })));
    let batches = run_batches(&server, project).await.expect("runs");
    let ys = batches[0].column(0);
    let list = ys.as_list::<i32>();
    let values = list.value(0);
    assert_eq!(
        values.as_primitive::<Int32Type>().values().to_vec(),
        vec![2, 3]
    );
}

/// `transform(xs, x_0 -> body)` over `SELECT 1000 AS x_0, named_struct('a', 7) AS s, array(1, 2) AS xs,
/// array(named_struct('a', 1)) AS ss`, with `body` the lambda's body.
async fn transform_with(
    server: &Running,
    body: pb::Expression,
    xs: &str,
) -> Result<Vec<RecordBatch>, tonic::Status> {
    use pb::expression::{
        ExprType, LambdaFunction, UnresolvedFunction, UnresolvedNamedLambdaVariable,
    };
    let input = relation(RelType::Sql(pb::Sql {
        query: "SELECT 1000 AS x_0, named_struct('a', 7) AS x_s, array(1, 2) AS xs, \
                array(named_struct('a', 1)) AS ss"
            .to_owned(),
        ..Default::default()
    }));
    let lambda = pb::Expression {
        common: None,
        expr_type: Some(ExprType::LambdaFunction(Box::new(LambdaFunction {
            function: Some(Box::new(body)),
            arguments: vec![UnresolvedNamedLambdaVariable {
                name_parts: vec!["x_0".to_owned()],
            }],
        }))),
    };
    let transformed = pb::Expression {
        common: None,
        expr_type: Some(ExprType::UnresolvedFunction(UnresolvedFunction {
            function_name: "transform".to_owned(),
            arguments: vec![attr(xs), lambda],
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
        })),
    };
    let project = relation(RelType::Project(Box::new(pb::Project {
        input: Some(Box::new(planned(7, input))),
        expressions: vec![transformed],
    })));
    run_batches(server, project).await
}

/// A captured column named as a lambda's parameter would read the parameter (the analyzer binds
/// names without a plan id in a lambda body to its parameters first), so the translator refuses it:
/// by its exact name, in another case, as `x_0.field`, and inside `expr()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_captured_column_named_as_a_lambda_parameter_is_refused() {
    let server = start().await;
    let expr = |text: &str| pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::ExpressionString(
            pb::expression::ExpressionString {
                expression: text.to_owned(),
            },
        )),
    };
    for (body, xs) in [
        (attr("x_0"), "xs"),
        (attr("X_0"), "xs"),
        (attr("x_0.a"), "ss"),
        (expr("x_0"), "xs"),
    ] {
        let status = transform_with(&server, body, xs)
            .await
            .expect_err("refused");
        assert_eq!(
            error_class(&status),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{status:?}"
        );
        assert!(status.message().contains("lambda parameter"), "{status:?}");
    }
}

/// A nested lambda that declares the outer parameter's name shadows it: its `x_0` is its own
/// parameter, not a captured column, so it is not refused (an outer name it does not declare still is).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nested_lambda_reusing_the_outer_parameter_name_is_not_a_capture() {
    let server = start().await;
    let expr = |text: &str| pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::ExpressionString(
            pb::expression::ExpressionString {
                expression: text.to_owned(),
            },
        )),
    };
    let batches = transform_with(
        &server,
        expr("size(transform(array(1), x_0 -> x_0 + 1))"),
        "xs",
    )
    .await
    .expect("the inner x_0 is the inner parameter");
    let list = batches[0].column(0).as_list::<i32>();
    assert_eq!(
        list.value(0).as_primitive::<Int32Type>().values().to_vec(),
        vec![1, 1]
    );
    let status = transform_with(
        &server,
        expr("size(transform(array(1), y -> x_0 + y))"),
        "xs",
    )
    .await
    .expect_err("an outer name the inner lambda does not declare is a capture");
    assert_eq!(error_class(&status), "KRISHIV_UNSUPPORTED_FEATURE");
}

/// A column of a `DataFrame` (`df["x_0"]`, with its plan id) in a lambda body is the plan's column,
/// as in Spark: it is not refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dataframe_column_named_as_a_lambda_parameter_reads_the_column() {
    let server = start().await;
    let body = column_of(7, "x_0");
    let batches = transform_with(&server, body, "xs").await.expect("runs");
    let list = batches[0].column(0).as_list::<i32>();
    assert_eq!(
        list.value(0).as_primitive::<Int32Type>().values().to_vec(),
        vec![1000, 1000]
    );
}

/// `relation` as a client's `DataFrame` sends it: with its `plan_id`.
fn planned(plan_id: i64, mut rel: pb::Relation) -> pb::Relation {
    rel.common = Some(pb::RelationCommon {
        plan_id: Some(plan_id),
        ..Default::default()
    });
    rel
}

/// `df["name"]` of the `DataFrame` with `plan_id`.
fn column_of(plan_id: i64, name: &str) -> pb::Expression {
    pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::UnresolvedAttribute(
            pb::expression::UnresolvedAttribute {
                unparsed_identifier: name.to_owned(),
                plan_id: Some(plan_id),
                is_metadata_column: None,
            },
        )),
    }
}

/// QA2-23: after `left.join(right, "id", "left")` a reference to either input's column resolves,
/// the merged-away key included (Spark 4.2 over Connect: `right["id"]` is the right side's own
/// key, NULL where nothing matched).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reference_to_an_input_resolves_after_a_using_join() {
    let server = start().await;
    let left = planned(
        1,
        sql("SELECT * FROM VALUES (1, 'x'), (2, 'x2') AS t(id, v)"),
    );
    let right = planned(
        2,
        sql("SELECT * FROM VALUES (1, 'y'), (3, 'y3') AS t(id, v)"),
    );
    let joined = relation(RelType::Join(Box::new(pb::Join {
        left: Some(Box::new(left)),
        right: Some(Box::new(right)),
        join_condition: None,
        join_type: pb::join::JoinType::LeftOuter as i32,
        using_columns: vec!["id".to_owned()],
        join_data_type: None,
    })));
    let picked = project(
        joined,
        vec![
            column_of(1, "id"),
            column_of(2, "id"),
            column_of(1, "v"),
            column_of(2, "v"),
        ],
    );
    assert_eq!(
        run(&server, picked).await.expect("runs"),
        strings(&[&["1", "1", "x", "y"], &["2", "NULL", "x2", "NULL"]])
    );
}

#[tokio::test]
async fn a_column_of_a_sql_dataframe_resolves_by_its_plan_id() {
    let server = start().await;
    let view = pb::CreateDataFrameViewCommand {
        input: Some(sql("SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(k, v)")),
        name: "pt".to_owned(),
        is_global: false,
        replace: false,
    };
    let command = pb::command::CommandType::CreateDataframeView(Box::new(view));
    let command = pb::Command {
        command_type: Some(command),
    };
    execute(&server, OpType::Command(Box::new(command)))
        .await
        .expect("view");
    for query in [
        "SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(k, v)",
        // A text that reads a view is lowered and expanded before analysis.
        "SELECT k, v FROM pt",
        "SELECT * FROM pt ORDER BY k LIMIT 5",
        "WITH c AS (SELECT k, v FROM pt) SELECT * FROM c",
        "WITH unused AS (SELECT 1) SELECT k, v FROM pt",
        "WITH c AS (SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(k, v)) SELECT * FROM c",
    ] {
        let df = || planned(7, sql(query));
        let rows = run(&server, project(df(), vec![column_of(7, "v")]))
            .await
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        assert_eq!(rows, strings(&[&["a"], &["b"]]), "{query}");
        // Through a relation that passes its input's columns on, too.
        let rows = run(
            &server,
            project(
                relation(RelType::Limit(Box::new(pb::Limit {
                    input: Some(Box::new(df())),
                    limit: 5,
                }))),
                vec![column_of(7, "k")],
            ),
        )
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"));
        assert_eq!(rows, strings(&[&["1"], &["2"]]), "{query}");
    }
}

// ---- statistics and parameterised SQL (QA2-22, S4M-4); expected values from Spark 4.3.0 ------

const STATS: &str = "SELECT * FROM VALUES (1, 'a', 1.5D, true, '10'), (2, 'b', NULL, false, 'x'), \
                     (3, NULL, 4.0D, true, '30'), (CAST(NULL AS INT), 'a', 2.0D, NULL, NULL) \
                     AS t(i, s, d, b, n)";

fn describe(input: pb::Relation, cols: &[&str]) -> pb::Relation {
    relation(RelType::Describe(Box::new(pb::StatDescribe {
        input: Some(Box::new(input)),
        cols: cols.iter().map(|c| (*c).to_owned()).collect(),
    })))
}

fn summary(input: pb::Relation, statistics: &[&str]) -> pb::Relation {
    relation(RelType::Summary(Box::new(pb::StatSummary {
        input: Some(Box::new(input)),
        statistics: statistics.iter().map(|c| (*c).to_owned()).collect(),
    })))
}

fn crosstab(input: pb::Relation, col1: &str, col2: &str) -> pb::Relation {
    relation(RelType::Crosstab(Box::new(pb::StatCrosstab {
        input: Some(Box::new(input)),
        col1: col1.to_owned(),
        col2: col2.to_owned(),
    })))
}

fn sorted(rows: &[&[&str]]) -> Vec<Vec<String>> {
    let mut out = strings(rows);
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn describe_gives_sparks_rows_for_numeric_and_string_columns() {
    let server = start().await;
    let rows = run(&server, describe(sql(STATS), &[])).await.expect("runs");
    assert_eq!(
        rows,
        sorted(&[
            &["count", "3", "3", "3", "3"],
            &["mean", "2.0", "NULL", "2.5", "20.0"],
            &[
                "stddev",
                "1.0",
                "NULL",
                "1.3228756555322954",
                "14.142135623730951"
            ],
            &["min", "1", "a", "1.5", "10"],
            &["max", "3", "b", "4.0", "x"],
        ])
    );
    let rows = run(&server, describe(sql(STATS), &["d", "i"]))
        .await
        .expect("runs");
    assert_eq!(
        rows,
        sorted(&[
            &["count", "3", "3"],
            &["mean", "2.5", "2.0"],
            &["stddev", "1.3228756555322954", "1.0"],
            &["min", "1.5", "1"],
            &["max", "4.0", "3"],
        ])
    );
    let rows = run(&server, describe(sql(STATS), &["b"]))
        .await
        .expect("runs");
    assert_eq!(
        rows,
        sorted(&[&["count"], &["mean"], &["stddev"], &["min"], &["max"]])
    );
    // `describe("*")` is every column.
    let rows = run(&server, describe(sql(STATS), &["*"]))
        .await
        .expect("runs");
    assert_eq!(
        rows,
        sorted(&[
            &["count", "3", "3", "3", "3"],
            &["mean", "2.0", "NULL", "2.5", "20.0"],
            &[
                "stddev",
                "1.0",
                "NULL",
                "1.3228756555322954",
                "14.142135623730951"
            ],
            &["min", "1", "a", "1.5", "10"],
            &["max", "3", "b", "4.0", "x"],
        ])
    );
    // A statistics relation may be another's input.
    let counted = "SELECT i, d FROM VALUES (1, 1.5D), (3, 4.5D) AS t(i, d)";
    let renamed = relation(RelType::ToDf(Box::new(pb::ToDf {
        input: Some(Box::new(describe(sql(counted), &["i"]))),
        column_names: vec!["statistic".to_owned(), "i".to_owned()],
    })));
    let rows = run(&server, describe(renamed, &["i"])).await.expect("runs");
    assert!(rows.contains(&strings(&[&["count", "5"]])[0]), "{rows:?}");
    // Outer statistics over a result that has a `summary` column is refused by name.
    let nested = summary(describe(sql(counted), &["i"]), &["count"]);
    let status = run(&server, nested).await.expect_err("refused");
    assert_eq!(error_class(&status), "KRISHIV_UNSUPPORTED_FEATURE");
    let pairs = "SELECT 'a' AS k, 'k_v' AS v";
    let status = run(&server, crosstab(sql(pairs), "k", "v"))
        .await
        .expect_err("refused");
    assert_eq!(error_class(&status), "KRISHIV_UNSUPPORTED_FEATURE");
    for (cols, class) in [
        (&["i", "i"][..], "AMBIGUOUS_REFERENCE"),
        (&["zz"][..], "UNRESOLVED_COLUMN.WITH_SUGGESTION"),
    ] {
        let status = run(&server, describe(sql(STATS), cols))
            .await
            .expect_err("refused");
        assert_eq!(error_class(&status), class);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn summary_gives_sparks_statistics_and_errors() {
    let server = start().await;
    let rows = run(&server, summary(sql(STATS), &[])).await.expect("runs");
    assert_eq!(
        rows,
        sorted(&[
            &["count", "3", "3", "3", "3"],
            &["mean", "2.0", "NULL", "2.5", "20.0"],
            &[
                "stddev",
                "1.0",
                "NULL",
                "1.3228756555322954",
                "14.142135623730951"
            ],
            &["min", "1", "a", "1.5", "10"],
            &["25%", "1", "NULL", "1.5", "10.0"],
            &["50%", "2", "NULL", "2.0", "10.0"],
            &["75%", "3", "NULL", "4.0", "30.0"],
            &["max", "3", "b", "4.0", "x"],
        ])
    );
    let asked = [
        "count",
        "count_distinct",
        "approx_count_distinct",
        "33%",
        "MIN",
        "Max",
    ];
    let rows = run(&server, summary(sql(STATS), &asked))
        .await
        .expect("runs");
    assert_eq!(
        rows,
        sorted(&[
            &["count", "3", "3", "3", "3"],
            &["count_distinct", "3", "2", "3", "3"],
            &["approx_count_distinct", "3", "2", "3", "3"],
            &["33%", "1", "NULL", "1.5", "10.0"],
            &["MIN", "1", "a", "1.5", "10"],
            &["Max", "3", "b", "4.0", "x"],
        ])
    );
    for (statistics, class) in [
        (&["foo"][..], "UNRECOGNIZED_STATISTIC"),
        (&["x%"][..], "UNRECOGNIZED_STATISTIC"),
        (&["101%"][..], "KRISHIV_STATISTICS_PERCENTILE_OUT_OF_RANGE"),
        (&["count", "count"][..], "DUPLICATED_MAP_KEY"),
    ] {
        let status = run(&server, summary(sql(STATS), statistics))
            .await
            .expect_err("refused");
        assert_eq!(error_class(&status), class, "{statistics:?}");
    }
    // The dedup policy keeps the last of a repeated statistic instead.
    let server = start_with(Some(("spark.sql.mapKeyDedupPolicy", "LAST_WIN"))).await;
    let rows = run(&server, summary(sql(STATS), &["count", "count"]))
        .await
        .expect("runs");
    assert_eq!(
        rows,
        strings(&[
            &["count", "3", "3", "3", "3"],
            &["count", "3", "3", "3", "3"]
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn describe_tells_columns_apart_by_case_when_the_session_does() {
    let server = start_with(Some(("spark.sql.caseSensitive", "true"))).await;
    let input = "SELECT * FROM VALUES (1, 10), (3, 30) AS t(a, A)";
    let rows = run(&server, describe(sql(input), &["A", "a"]))
        .await
        .expect("runs");
    assert_eq!(
        rows,
        sorted(&[
            &["count", "2", "2"],
            &["mean", "20.0", "2.0"],
            &["stddev", "14.142135623730951", "1.4142135623730951"],
            &["min", "10", "1"],
            &["max", "30", "3"],
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statistics_relation_without_an_input_is_refused() {
    let server = start().await;
    let bare = relation(RelType::Describe(Box::new(pb::StatDescribe {
        input: None,
        cols: Vec::new(),
    })));
    let status = run(&server, bare).await.expect_err("refused");
    assert!(
        status.message().contains("needs an input relation"),
        "{status:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crosstab_counts_pairs_with_columns_in_text_order() {
    let server = start().await;
    let pairs = "SELECT * FROM VALUES (1, 11), (1, 11), (3, 10), (4, 8), (4, 8), \
                 (CAST(NULL AS INT), CAST(NULL AS INT)), (CAST(NULL AS INT), 11) AS t(c1, c2)";
    let batches = run_batches(&server, crosstab(sql(pairs), "c1", "c2"))
        .await
        .expect("runs");
    let names: Vec<String> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["c1_c2", "10", "11", "8", "null"]);
    let mut rows: Vec<Vec<String>> = batches.iter().flat_map(text_rows).collect();
    rows.sort();
    assert_eq!(
        rows,
        sorted(&[
            &["1", "0", "2", "0", "0"],
            &["3", "1", "0", "0", "0"],
            &["4", "0", "0", "2", "0"],
            &["null", "0", "1", "0", "1"],
        ])
    );
    let empty = format!("SELECT * FROM ({pairs}) WHERE false");
    let rows = run(&server, crosstab(sql(&empty), "c1", "c2"))
        .await
        .expect("runs");
    assert!(rows.is_empty(), "{rows:?}");
    let server = start_with(Some(("spark.sql.pivotMaxValues", "1"))).await;
    let status = run(&server, crosstab(sql(pairs), "c1", "c2"))
        .await
        .expect_err("refused");
    // A legacy class has no bracketed prefix.
    assert!(
        status
            .message()
            .starts_with("The pivot column c2 has more than 1 distinct values"),
        "{status:?}"
    );
}

/// Runs a `sql_command` and returns the relation its result names.
async fn sql_command(
    run: &Running,
    command: pb::SqlCommand,
) -> Result<pb::Relation, tonic::Status> {
    let request = pb::ExecutePlanRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext {
            user_id: "someone".to_owned(),
            ..Default::default()
        }),
        plan: Some(pb::Plan {
            op_type: Some(OpType::Command(Box::new(pb::Command {
                command_type: Some(pb::command::CommandType::SqlCommand(Box::new(command))),
            }))),
        }),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let mut stream = grpc
        .server_streaming(
            tonic::Request::new(request),
            "/spark.connect.SparkConnectService/ExecutePlan"
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await?
        .into_inner();
    let mut answer = None;
    while let Some(response) = stream.message().await? {
        if let Some(ResponseType::SqlCommandResult(result)) = response.response_type {
            answer = result.relation;
        }
    }
    Ok(answer.expect("a sql_command_result"))
}

fn parameterised(query: &str, named: &[(&str, i64)], positional: &[i64]) -> pb::SqlCommand {
    let value = |v: i64| pb::Expression {
        common: None,
        expr_type: Some(pb::expression::ExprType::Literal(lit(
            pb::expression::literal::LiteralType::Long(v),
        ))),
    };
    pb::SqlCommand {
        input: Some(relation(RelType::Sql(pb::Sql {
            query: query.to_owned(),
            named_arguments: named
                .iter()
                .map(|(k, v)| ((*k).to_owned(), value(*v)))
                .collect(),
            pos_arguments: positional.iter().map(|v| value(*v)).collect(),
            ..Default::default()
        }))),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_parameters_are_bound_by_name_and_position() {
    let server = start().await;
    let query = "SELECT id FROM range(5) WHERE id > :m AND ':m' = ':m' ORDER BY id";
    let answer = sql_command(&server, parameterised(query, &[("m", 2)], &[]))
        .await
        .expect("binds");
    assert_eq!(
        run(&server, answer).await.expect("runs"),
        strings(&[&["3"], &["4"]])
    );
    let answer = sql_command(&server, parameterised("SELECT ?, ? - 1", &[], &[7, -3]))
        .await
        .expect("binds");
    assert_eq!(
        run(&server, answer).await.expect("runs"),
        strings(&[&["7", "-4"]])
    );
    // A root relation carrying its own parameters binds them too.
    let root = parameterised("SELECT :a AS a", &[("a", 9)], &[]).input;
    let rows = run(&server, root.expect("input")).await.expect("runs");
    assert_eq!(rows, strings(&[&["9"]]));
    for (command, class) in [
        (
            parameterised("SELECT :a, :b", &[("a", 1)], &[]),
            "UNBOUND_SQL_PARAMETER",
        ),
        (
            parameterised("SELECT :A", &[("a", 1)], &[]),
            "UNBOUND_SQL_PARAMETER",
        ),
        (
            parameterised("SELECT :a", &[], &[1]),
            "UNBOUND_SQL_PARAMETER",
        ),
        (
            parameterised("SELECT ?", &[("a", 1)], &[]),
            "UNBOUND_SQL_PARAMETER",
        ),
        (
            parameterised("SELECT :a, ?", &[("a", 1)], &[]),
            "INVALID_QUERY_MIXED_QUERY_PARAMETERS",
        ),
    ] {
        let status = sql_command(&server, command).await.expect_err("refused");
        assert_eq!(error_class(&status), class);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_parameters_are_bound_again_at_each_analysis() {
    let server = start().await;
    let value = "it's a\\b' OR 1=1 --";
    let command = pb::SqlCommand {
        input: Some(relation(RelType::Sql(pb::Sql {
            query: "SELECT :n AS n".to_owned(),
            named_arguments: std::iter::once((
                "n".to_owned(),
                pb::Expression {
                    common: None,
                    expr_type: Some(pb::expression::ExprType::Literal(lit(
                        pb::expression::literal::LiteralType::String(value.to_owned()),
                    ))),
                },
            ))
            .collect(),
            ..Default::default()
        }))),
        ..Default::default()
    };
    let answer = sql_command(&server, command).await.expect("binds");
    assert_eq!(
        run(&server, answer.clone()).await.expect("runs"),
        strings(&[&[value]])
    );
    // Under escaped literals the value cannot be written into the text: refused, not changed.
    let set = pb::SqlCommand {
        input: Some(sql("SET spark.sql.parser.escapedStringLiterals=true")),
        ..Default::default()
    };
    sql_command(&server, set).await.expect("sets");
    let status = run(&server, answer).await.expect_err("refused");
    assert_eq!(error_class(&status), "KRISHIV_UNSUPPORTED_FEATURE");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crosstab_over_its_cells_is_refused() {
    let server = start().await;
    // 1,000 count columns leave room for 9,990 rows of 10,000,000 cells.
    let pairs = "SELECT id AS k, id % 1000 AS v FROM range(10000)";
    let status = run(&server, crosstab(sql(pairs), "k", "v"))
        .await
        .expect_err("refused");
    assert_eq!(error_class(&status), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(status.message().contains("10000000 cells"), "{status:?}");
    // More count columns than the server builds, whatever `spark.sql.pivotMaxValues` allows.
    let server = start_with(Some(("spark.sql.pivotMaxValues", "2000000"))).await;
    let pairs = "SELECT 1 AS k, id AS v FROM range(100001)";
    let status = run(&server, crosstab(sql(pairs), "k", "v"))
        .await
        .expect_err("refused");
    assert!(
        status.message().contains("100000 distinct values"),
        "{status:?}"
    );
    // Few cells, but 65 keys of a mebibyte each.
    let pairs = "SELECT concat(repeat('x', 1048576), id) AS k, 1 AS v FROM range(65)";
    let status = run(&server, crosstab(sql(pairs), "k", "v"))
        .await
        .expect_err("refused");
    assert!(status.message().contains("67108864 bytes"), "{status:?}");
}

/// The column names of `AnalyzePlan(Schema)` over `rel`.
async fn schema_names(run: &Running, rel: pb::Relation) -> Result<Vec<String>, tonic::Status> {
    use pb::analyze_plan_request::{Analyze, Schema};
    use pb::analyze_plan_response::Result as Answer;
    let request = pb::AnalyzePlanRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext {
            user_id: "someone".to_owned(),
            ..Default::default()
        }),
        analyze: Some(Analyze::Schema(Box::new(Schema {
            plan: Some(pb::Plan {
                op_type: Some(OpType::Root(Box::new(rel))),
            }),
        }))),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let response = grpc
        .unary(
            tonic::Request::new(request),
            "/spark.connect.SparkConnectService/AnalyzePlan"
                .parse()
                .expect("path"),
            tonic_prost::ProstCodec::<pb::AnalyzePlanRequest, pb::AnalyzePlanResponse>::default(),
        )
        .await?
        .into_inner();
    let answer = response.result.and_then(|result| match result {
        Answer::Schema(s) => s.schema.and_then(|s| s.kind),
        _ => None,
    });
    let columns = answer.and_then(|kind| match kind {
        pb::data_type::Kind::Struct(columns) => Some(columns),
        _ => None,
    });
    let columns = columns.expect("a struct schema");
    Ok(columns.fields.into_iter().map(|f| f.name).collect())
}

/// Spark 4.2.0 builds `describe` and `summary` lazily: their schema is answered over rows that
/// fail to evaluate, and the failure belongs to the execution.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schema_request_does_not_run_the_statistics() {
    let server = start_with(Some(("spark.sql.ansi.enabled", "true"))).await;
    let bad = "SELECT CAST(IF(id = 1, 'x', '1') AS INT) AS v, id FROM range(3)";
    for rel in [
        describe(sql(bad), &[]),
        summary(sql(bad), &["count", "50%"]),
        describe(describe(sql(bad), &[]), &["v"]),
    ] {
        let names = schema_names(&server, rel.clone()).await.expect("analyzes");
        assert_eq!(names.first().map(String::as_str), Some("summary"));
        assert_eq!(names.get(1).map(String::as_str), Some("v"));
        let status = run(&server, rel).await.expect_err("runs the cast");
        assert_eq!(error_class(&status), "CAST_INVALID_INPUT");
    }
    // The checks that come before the rows are looked at still fail the schema request.
    let status = schema_names(&server, summary(sql(bad), &["foo"]))
        .await
        .expect_err("refused");
    assert_eq!(error_class(&status), "UNRECOGNIZED_STATISTIC");
    // `crosstab` names its columns after the values, so it is eager, as in Spark; the
    // statistics it reads are computed for it.
    let names = schema_names(
        &server,
        crosstab(describe(sql(VALUES), &["id"]), "summary", "id"),
    )
    .await
    .expect("analyzes");
    assert_eq!(names.len(), 6, "{names:?}");
    let status = schema_names(&server, crosstab(sql(bad), "v", "id"))
        .await
        .expect_err("runs the cast");
    assert_eq!(error_class(&status), "CAST_INVALID_INPUT");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_describes_compute_each_layer_once() {
    let server = start().await;
    let rows: usize = run_batches(&server, nested_describes(8))
        .await
        .expect("runs")
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 5);
    // Deeper than the worker's stack holds: refused, not a crash.
    for layers in [9, 40] {
        let status = run(&server, nested_describes(layers))
            .await
            .expect_err("refused");
        assert_eq!(error_class(&status), "KRISHIV_UNSUPPORTED_FEATURE");
        assert!(
            status.message().contains("inside one another"),
            "{status:?}"
        );
    }
}

/// `layers` calls of `describe`, each over the renamed result of the one below.
fn nested_describes(layers: usize) -> pb::Relation {
    let mut input = sql("SELECT id FROM range(3)");
    let mut names = vec!["id".to_owned()];
    for layer in 0..layers {
        let described = relation(RelType::Describe(Box::new(pb::StatDescribe {
            input: Some(Box::new(input)),
            cols: Vec::new(),
        })));
        names.insert(0, format!("c{layer}"));
        input = relation(RelType::ToDf(Box::new(pb::ToDf {
            input: Some(Box::new(described)),
            column_names: names.clone(),
        })));
    }
    input
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn summary_of_no_column_answers_the_names_as_written() {
    let server = start().await;
    let input = "SELECT true AS b";
    for statistics in [&["foo"][..], &["count", "count"][..]] {
        let rows = run(&server, summary(sql(input), statistics))
            .await
            .expect("runs");
        let mut expected: Vec<Vec<String>> =
            statistics.iter().map(|s| vec![(*s).to_owned()]).collect();
        expected.sort();
        assert_eq!(rows, expected);
    }
    for (statistics, class) in [
        (&["x%"][..], "UNRECOGNIZED_STATISTIC"),
        (&["101%"][..], "KRISHIV_STATISTICS_PERCENTILE_OUT_OF_RANGE"),
    ] {
        let status = run(&server, summary(sql(input), statistics))
            .await
            .expect_err("refused");
        assert_eq!(error_class(&status), class, "{statistics:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_reads_the_data_frames_it_is_given() {
    let server = start().await;
    let referencing = |query: &str, named: &[(&str, i64)]| {
        let root = parameterised(query, named, &[]).input.expect("input");
        let reference = relation(RelType::SubqueryAlias(Box::new(pb::SubqueryAlias {
            input: Some(Box::new(sql("SELECT id FROM range(5)"))),
            alias: "frame_0".to_owned(),
            qualifier: Vec::new(),
        })));
        pb::SqlCommand {
            input: Some(relation(RelType::WithRelations(Box::new(
                pb::WithRelations {
                    root: Some(Box::new(root)),
                    references: vec![reference],
                },
            )))),
            ..Default::default()
        }
    };
    let query = "WITH big AS (SELECT * FROM frame_0 WHERE id > :m) \
                 SELECT count(*) FROM big WHERE id IN (SELECT id FROM frame_0)";
    let answer = sql_command(&server, referencing(query, &[("m", 1)]))
        .await
        .expect("analyzes");
    assert_eq!(
        run(&server, answer).await.expect("runs"),
        strings(&[&["3"]])
    );
    // As Spark 4.2.0 (a run of `transformWithRelations`): the reference replaces a client view
    // of its alias and the name is gone afterwards.
    sql_command(
        &server,
        parameterised("CREATE TEMP VIEW frame_0 AS SELECT 7 AS id", &[], &[]),
    )
    .await
    .expect("creates");
    sql_command(&server, referencing("SELECT * FROM frame_0", &[]))
        .await
        .expect("analyzes");
    let status = run(&server, sql("SELECT id FROM frame_0"))
        .await
        .expect_err("dropped");
    assert_eq!(error_class(&status), "TABLE_OR_VIEW_NOT_FOUND");
    // Its errors surface at `sql()`, as Spark's do, and the client view is gone then too.
    sql_command(
        &server,
        parameterised("CREATE TEMP VIEW frame_0 AS SELECT 7 AS id", &[], &[]),
    )
    .await
    .expect("creates");
    let status = sql_command(&server, referencing("SELECT nope FROM frame_0", &[]))
        .await
        .expect_err("refused");
    assert_eq!(error_class(&status), "UNRESOLVED_COLUMN.WITH_SUGGESTION");
    let status = run(&server, sql("SELECT id FROM frame_0"))
        .await
        .expect_err("dropped");
    assert_eq!(error_class(&status), "TABLE_OR_VIEW_NOT_FOUND");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sql_command_runs_with_the_data_frames_it_is_given() {
    let server = start().await;
    let with_frames = |query: &str, frames: &[(&str, &str)]| pb::SqlCommand {
        input: Some(relation(RelType::WithRelations(Box::new(
            pb::WithRelations {
                root: Some(Box::new(
                    parameterised(query, &[], &[]).input.expect("input"),
                )),
                references: frames
                    .iter()
                    .map(|(alias, query)| {
                        relation(RelType::SubqueryAlias(Box::new(pb::SubqueryAlias {
                            input: Some(Box::new(sql(query))),
                            alias: (*alias).to_owned(),
                            qualifier: Vec::new(),
                        })))
                    })
                    .collect(),
            },
        )))),
        ..Default::default()
    };
    let with_frame = |query: &str| with_frames(query, &[("frame_0", "SELECT id FROM range(3)")]);
    // As Spark 4.2.0: the command runs at `sql()`, once.
    sql_command(
        &server,
        with_frame("CREATE TEMP VIEW kept AS SELECT * FROM frame_0"),
    )
    .await
    .expect("runs");
    // The argument is gone afterwards, so the view over it cannot be read.
    for query in ["SELECT * FROM kept", "SELECT * FROM frame_0"] {
        let status = run(&server, sql(query)).await.expect_err("dropped");
        assert_eq!(error_class(&status), "TABLE_OR_VIEW_NOT_FOUND", "{query}");
    }
    sql_command(
        &server,
        with_frame("CACHE TABLE held AS SELECT * FROM frame_0"),
    )
    .await
    .expect("runs");
    // The command ran: `held` exists, and reading it fails on the argument it was made from (the
    // error names `frame_0`, not `held`).
    let status = run(&server, sql("SELECT * FROM held"))
        .await
        .expect_err("reads the dropped argument");
    assert_eq!(error_class(&status), "TABLE_OR_VIEW_NOT_FOUND");
    // The error names the argument `held` was made from, so `held` itself exists (a command that
    // returned success without running would say `held` is not found).
    assert!(status.message().contains("frame_0"), "{}", status.message());
    assert!(!status.message().contains("`held`"), "{}", status.message());
    assert!(status.message().contains("`frame_0`"), "{status:?}");
    // As Spark 4.2.0 (a run): an argument replaces a view of the client's under its alias, and
    // the name is gone afterwards, so a view over it cannot be read either.
    sql_command(
        &server,
        parameterised("CREATE TEMP VIEW frame_0 AS SELECT 7 AS id", &[], &[]),
    )
    .await
    .expect("creates");
    sql_command(
        &server,
        with_frame("CREATE TEMP VIEW other AS SELECT * FROM frame_0"),
    )
    .await
    .expect("replaces");
    for query in ["SELECT id FROM frame_0", "SELECT * FROM other"] {
        let status = run(&server, sql(query)).await.expect_err("dropped");
        assert_eq!(error_class(&status), "TABLE_OR_VIEW_NOT_FOUND", "{query}");
    }
    // Two arguments under one alias: the later one is read (Spark 4.2.0 inserts 5).
    sql_command(
        &server,
        parameterised("CREATE TABLE t_dup (n BIGINT) USING parquet", &[], &[]),
    )
    .await
    .expect("creates");
    sql_command(
        &server,
        with_frames(
            "INSERT INTO t_dup SELECT count(*) FROM f",
            &[("f", "SELECT 1 AS id"), ("f", "SELECT id FROM range(5)")],
        ),
    )
    .await
    .expect("inserts");
    assert_eq!(
        run(&server, sql("SELECT n FROM t_dup"))
            .await
            .expect("reads"),
        strings(&[&["5"]])
    );
    let status = run(&server, sql("SELECT * FROM f"))
        .await
        .expect_err("dropped");
    assert_eq!(error_class(&status), "TABLE_OR_VIEW_NOT_FOUND");
    // Commands of one session that bind the same alias run one after the other: each reads its own
    // argument, and none drops the view of another.
    let tables: Vec<String> = (0..4).map(|n| format!("t_conc_{n}")).collect();
    for table in &tables {
        sql_command(
            &server,
            parameterised(
                &format!("CREATE TABLE {table} (n BIGINT) USING parquet"),
                &[],
                &[],
            ),
        )
        .await
        .expect("creates");
    }
    let runs = tables.iter().enumerate().map(|(n, table)| {
        let query = format!("SELECT {n} AS id FROM range(3)");
        let command = with_frames(
            &format!("INSERT INTO {table} SELECT id FROM f"),
            &[("f", &query)],
        );
        sql_command(&server, command)
    });
    for done in futures::future::join_all(runs).await {
        done.expect("inserts");
    }
    for (n, table) in tables.iter().enumerate() {
        assert_eq!(
            run(
                &server,
                sql(&format!("SELECT count(*), min(n), max(n) FROM {table}"))
            )
            .await
            .expect("reads"),
            strings(&[&["3", &n.to_string(), &n.to_string()]]),
            "{table}"
        );
    }
}

/// Every case of a Spark 4.2.0 run of `StatApproxQuantile`
/// (`tests/scripts/gen_connect_approx_quantile_goldens.py`): values bit for bit, and the errors'
/// conditions and messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approx_quantile_answers_as_spark_does() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/spark-4.2.0/connect-approx-quantile.json"
    ))
    .expect("fixture");
    let server = start().await;
    let double =
        |v: &serde_json::Value| -> f64 { v.as_str().expect("a double").parse().expect("a double") };
    let mut failures = Vec::new();
    for case in fixture["cases"].as_array().expect("cases") {
        let name = case["name"].as_str().expect("name");
        let list = |key: &str| case[key].as_array().expect("list").clone();
        let rel = relation(RelType::ApproxQuantile(Box::new(pb::StatApproxQuantile {
            input: Some(Box::new(sql(case["input"].as_str().expect("input")))),
            cols: list("cols")
                .iter()
                .map(|c| c.as_str().expect("column").to_owned())
                .collect(),
            probabilities: list("probabilities").iter().map(&double).collect(),
            relative_error: double(&case["relative_error"]),
        })));
        let got = run_batches(&server, rel).await;
        let expected = &case["relation"];
        if let Some(error) = expected.get("error") {
            let Err(status) = got else {
                failures.push(format!("{name}: ran, Spark fails"));
                continue;
            };
            let message = status.message();
            let spark = error["message"].as_str().expect("message");
            let matches = match error["condition"].as_str() {
                Some(condition) if condition.starts_with("UNRESOLVED_COLUMN") => {
                    error_class(&status).starts_with("UNRESOLVED_COLUMN")
                }
                Some(condition) => error_class(&status) == condition,
                None if spark.starts_with("requirement failed") => message.contains(spark),
                None => error_class(&status) == "KRISHIV_STATISTICS_REQUIREMENT",
            };
            if !matches {
                failures.push(format!("{name}: {message}\n  Spark: {spark}"));
            }
            continue;
        }
        let batches = match got {
            Ok(batches) => batches,
            Err(status) => {
                failures.push(format!("{name}: {}", status.message()));
                continue;
            }
        };
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let Some(batch) = batches.iter().find(|b| b.num_rows() > 0) else {
            failures.push(format!("{name}: no row"));
            continue;
        };
        let outer = batch.column(0).as_list::<i32>().value(0);
        let outer = outer.as_list::<i32>();
        let values: Vec<Vec<u64>> = (0..outer.len())
            .map(|i| {
                let inner = outer.value(i);
                let inner = inner.as_primitive::<arrow_array::types::Float64Type>();
                inner.values().iter().map(|v| v.to_bits()).collect()
            })
            .collect();
        let spark: Vec<Vec<u64>> = expected["value"]
            .as_array()
            .expect("value")
            .iter()
            .map(|column| {
                let column = column.as_array().expect("column");
                column.iter().map(|v| double(v).to_bits()).collect()
            })
            .collect();
        let schema = batch.schema();
        let field = schema.field(0);
        if rows != 1 || field.name() != "approx_quantile" || field.is_nullable() || values != spark
        {
            failures.push(format!(
                "{name}: {rows} rows, {field:?}, {values:?}, Spark {spark:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// `values` as sorted text, for the column types whose values the fixture records as plain JSON.
fn freq_items_text(values: &dyn Array) -> Option<Vec<String>> {
    use arrow_array::types::{Float32Type, Float64Type, Int8Type, Int16Type};
    let mut out: Vec<String> = match values.data_type() {
        DataType::Null => vec!["null".to_owned(); values.len()],
        DataType::Utf8 => {
            let a = values.as_string::<i32>();
            (0..a.len())
                .map(|i| {
                    if a.is_valid(i) {
                        a.value(i).to_owned()
                    } else {
                        "null".to_owned()
                    }
                })
                .collect()
        }
        DataType::Boolean => {
            let a = values.as_boolean();
            (0..a.len()).map(|i| a.value(i).to_string()).collect()
        }
        DataType::Int8 => values
            .as_primitive::<Int8Type>()
            .iter()
            .map(|v| v.map_or("null".to_owned(), |v| v.to_string()))
            .collect(),
        DataType::Int16 => values
            .as_primitive::<Int16Type>()
            .iter()
            .map(|v| v.map_or("null".to_owned(), |v| v.to_string()))
            .collect(),
        DataType::Int32 => values
            .as_primitive::<Int32Type>()
            .iter()
            .map(|v| v.map_or("null".to_owned(), |v| v.to_string()))
            .collect(),
        DataType::Int64 => values
            .as_primitive::<Int64Type>()
            .iter()
            .map(|v| v.map_or("null".to_owned(), |v| v.to_string()))
            .collect(),
        DataType::Float64 => values
            .as_primitive::<Float64Type>()
            .iter()
            .map(|v| v.map_or("null".to_owned(), |v| format!("{v:?}")))
            .collect(),
        DataType::Float32 => values
            .as_primitive::<Float32Type>()
            .iter()
            .map(|v| v.map_or("null".to_owned(), |v| format!("{:?}", f64::from(v))))
            .collect(),
        _ => return None,
    };
    out.sort();
    Some(out)
}

/// Every case of a Spark 4.2.0 run of `StatFreqItems`
/// (`tests/scripts/gen_connect_freq_items_goldens.py`): the schema, the number of items and, for
/// plain types, the items as a set (Spark's order is a Scala hash map's), and the errors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn freq_items_answers_as_spark_does() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/spark-4.2.0/connect-freq-items.json"
    ))
    .expect("fixture");
    let server = start().await;
    let mut failures = Vec::new();
    for case in fixture["cases"].as_array().expect("cases") {
        let name = case["name"].as_str().expect("name");
        // The Python client of the generator cannot read a year-month interval.
        if name == "type_year_month_interval" {
            continue;
        }
        let support = case["support"]
            .as_str()
            .map(|s| s.parse::<f64>().expect("a double"));
        let rel = relation(RelType::FreqItems(Box::new(pb::StatFreqItems {
            input: Some(Box::new(sql(case["input"].as_str().expect("input")))),
            cols: case["cols"]
                .as_array()
                .expect("cols")
                .iter()
                .map(|c| c.as_str().expect("column").to_owned())
                .collect(),
            support,
        })));
        let got = run_batches(&server, rel).await;
        let expected = &case["relation"];
        if let Some(error) = expected.get("error") {
            let Err(status) = got else {
                failures.push(format!("{name}: ran, Spark fails"));
                continue;
            };
            let spark = error["message"].as_str().expect("message");
            let ok = match error["condition"].as_str() {
                Some(c) if c.starts_with("UNRESOLVED_COLUMN") => {
                    error_class(&status).starts_with("UNRESOLVED_COLUMN")
                }
                Some(c) => error_class(&status) == c,
                None => status.message().contains(spark),
            };
            if !ok {
                failures.push(format!("{name}: {}\n  Spark: {spark}", status.message()));
            }
            continue;
        }
        let batches = match got {
            Ok(b) => b,
            Err(status) => {
                failures.push(format!("{name}: {}", status.message()));
                continue;
            }
        };
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let columns = expected["columns"].as_array().expect("columns");
        let schema = expected["arrow_schema"].as_array().expect("schema");
        if Some(rows)
            != expected["row_count"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
        {
            failures.push(format!("{name}: {rows} rows"));
            continue;
        }
        let Some(batch) = batches.iter().find(|b| b.num_rows() > 0) else {
            continue;
        };
        if batch.num_columns() != columns.len() {
            failures.push(format!("{name}: {} columns", batch.num_columns()));
            continue;
        }
        for (i, spark) in columns.iter().enumerate() {
            let field = batch.schema().field(i).clone();
            let list = batch.column(i).as_list::<i32>();
            let items = list.value(0);
            let spark_items = spark["sorted_items"].as_array().expect("items");
            let element_nullable = !schema[i]["type"]
                .as_str()
                .expect("type")
                .ends_with("not null>");
            let DataType::List(element) = field.data_type() else {
                failures.push(format!("{name}: {field:?} is no list"));
                continue;
            };
            if field.name() != schema[i]["name"].as_str().expect("name")
                || field.is_nullable()
                || element.is_nullable() != element_nullable
                || items.len() != spark_items.len()
            {
                failures.push(format!(
                    "{name}: {field:?}, {} items, Spark {spark_items:?}",
                    items.len()
                ));
                continue;
            }
            if let Some(got) = freq_items_text(items.as_ref()) {
                let float = matches!(items.data_type(), DataType::Float32 | DataType::Float64);
                let mut want: Vec<String> = spark_items
                    .iter()
                    .map(|v| match v {
                        serde_json::Value::Null => "null".to_owned(),
                        serde_json::Value::String(s) if float => {
                            format!("{:?}", s.parse::<f64>().expect("a double"))
                        }
                        serde_json::Value::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .collect();
                want.sort();
                if got != want {
                    failures.push(format!("{name}: {got:?}, Spark {want:?}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// freqItems streams the input: over many batches its answer is still the majority value, and
/// it is held as a buffer of `1 / support` keys, not as the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn freq_items_streams_more_rows_than_one_batch() {
    let server = start().await;
    let rel = relation(RelType::FreqItems(Box::new(pb::StatFreqItems {
        input: Some(Box::new(sql(
            "SELECT CASE WHEN id % 4 = 0 THEN CAST(id AS BIGINT) ELSE 7 END AS v FROM range(1000000)",
        ))),
        cols: vec!["v".to_owned()],
        support: Some(0.5),
    })));
    let batches = run_batches(&server, rel).await.expect("freqItems");
    let batch = batches.iter().find(|b| b.num_rows() > 0).expect("a row");
    let items = batch.column(0).as_list::<i32>().value(0);
    let got = freq_items_text(items.as_ref()).expect("text");
    assert!(got.contains(&"7".to_owned()), "{got:?}");
    assert!(got.len() <= 2, "{got:?}");
}

fn nearest(ranking: Option<pb::Expression>, k: i32, mode: &str) -> pb::Relation {
    let side = |query: &str| {
        Some(Box::new(relation(RelType::Sql(pb::Sql {
            query: query.to_owned(),
            ..Default::default()
        }))))
    };
    relation(RelType::NearestByJoin(Box::new(pb::NearestByJoin {
        left: side("SELECT * FROM VALUES (1, 10), (2, 20) AS u(id, s)"),
        right: side("SELECT * FROM VALUES ('A', 11), ('B', 22), ('C', 5) AS p(name, t)"),
        ranking_expression: ranking,
        num_results: k,
        join_type: "inner".to_owned(),
        mode: mode.to_owned(),
        direction: "similarity".to_owned(),
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nearest_by_join_keeps_the_best_ranked_rows() {
    let server = start().await;
    let mut rows = run(&server, nearest(Some(attr("t")), 1, "exact"))
        .await
        .unwrap();
    rows.sort();
    assert_eq!(
        rows,
        strings(&[&["1", "10", "B", "22"], &["2", "20", "B", "22"]])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nearest_by_join_refuses_what_spark_refuses() {
    let server = start().await;
    for (rel, class) in [
        (
            nearest(Some(attr("t")), 0, "exact"),
            "NEAREST_BY_JOIN.NUM_RESULTS_OUT_OF_RANGE",
        ),
        (
            nearest(Some(attr("t")), 1, "fast"),
            "NEAREST_BY_JOIN.UNSUPPORTED_MODE",
        ),
        (
            nearest(Some(attr("t")), 1, ""),
            "CONNECT_INVALID_PLAN.ASSERTION_FAILURE",
        ),
        (
            nearest(None, 1, "exact"),
            "CONNECT_INVALID_PLAN.ASSERTION_FAILURE",
        ),
    ] {
        let status = run(&server, rel).await.expect_err("refused");
        assert_eq!(error_class(&status), class);
    }
}

/// A cell as the fixture records it: PySpark's `Row` as an object, a map as
/// an object, a list as an array.
fn json_cell(array: &dyn Array, row: usize) -> serde_json::Value {
    use serde_json::Value;
    if array.is_null(row) {
        return Value::Null;
    }
    match array.data_type() {
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).into(),
        DataType::Utf8 => array.as_string::<i32>().value(row).into(),
        DataType::List(_) => {
            let values = array.as_list::<i32>().value(row);
            (0..values.len())
                .map(|i| json_cell(&values, i))
                .collect::<Vec<_>>()
                .into()
        }
        DataType::Struct(fields) => Value::Object(
            fields
                .iter()
                .zip(array.as_struct().columns())
                .map(|(f, c)| (f.name().clone(), json_cell(c, row)))
                .collect(),
        ),
        DataType::Map(..) => {
            let entries = array.as_map().value(row);
            Value::Object(
                (0..entries.len())
                    .map(|i| {
                        let key = entries.column(0).as_string::<i32>().value(i).to_owned();
                        (key, json_cell(entries.column(1), i))
                    })
                    .collect(),
            )
        }
        other => panic!("unexpected type {other}"),
    }
}

/// A column as Spark's schema JSON writes it, without the metadata.
fn spark_field(name: &str, data_type: &DataType, nullable: bool) -> serde_json::Value {
    serde_json::json!({"name": name, "nullable": nullable, "type": spark_type(data_type)})
}

fn spark_type(data_type: &DataType) -> serde_json::Value {
    let fields = |fields: &arrow_schema::Fields| -> Vec<serde_json::Value> {
        fields
            .iter()
            .map(|f| spark_field(f.name(), f.data_type(), f.is_nullable()))
            .collect()
    };
    match data_type {
        DataType::Int32 => "integer".into(),
        DataType::Utf8 => "string".into(),
        DataType::Struct(f) => serde_json::json!({"type": "struct", "fields": fields(f)}),
        DataType::List(e) => serde_json::json!({
            "type": "array",
            "elementType": spark_type(e.data_type()),
            "containsNull": e.is_nullable(),
        }),
        other => panic!("unexpected type {other}"),
    }
}

/// `value` without its `metadata` entries.
fn without_metadata(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(o) => o
            .iter()
            .filter(|(k, _)| *k != "metadata")
            .map(|(k, v)| (k.clone(), without_metadata(v)))
            .collect::<serde_json::Map<_, _>>()
            .into(),
        serde_json::Value::Array(a) => a.iter().map(without_metadata).collect::<Vec<_>>().into(),
        other => other.clone(),
    }
}

/// `col[k]`, `getField`, `withField` and `dropFields`: the plans PySpark 4.2
/// sends, replayed (`gen_connect_complex_access_goldens.py`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complex_access_answers_as_spark_does() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/spark-4.2.0/connect-complex-access.json"
    ))
    .expect("fixture");
    let server = start().await;
    let non_ansi = start_with(Some(("spark.sql.ansi.enabled", "false"))).await;
    let mut failures = Vec::new();
    for case in fixture["cases"].as_array().expect("cases") {
        let name = case["name"].as_str().expect("name");
        let server = if case["ansi"] == false {
            &non_ansi
        } else {
            &server
        };
        let hex = case["plan"].as_str().expect("plan");
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
            .collect();
        let plan = <pb::Plan as prost::Message>::decode(bytes.as_slice()).expect("plan");
        let got = execute_batches(server, plan.op_type.clone().expect("op type")).await;
        if let Some(error) = case.get("error") {
            let spark = error["condition"].as_str().expect("condition");
            match got {
                Ok(_) => failures.push(format!("{name}: ran, Spark fails with {spark}")),
                Err(status) if error_class(&status) != spark => {
                    failures.push(format!("{name}: {}, Spark {spark}", status.message()));
                }
                Err(status) => {
                    let message = error["message"].as_str().expect("message");
                    if !status.message().contains(message) {
                        failures.push(format!("{name}: {}\n  Spark: {message}", status.message()));
                    }
                }
            }
            continue;
        }
        let batches = match got {
            Ok(batches) => batches,
            Err(status) => {
                failures.push(format!("{name}: {}", status.message()));
                continue;
            }
        };
        let rows: Vec<Vec<serde_json::Value>> = batches
            .iter()
            .flat_map(|b| {
                (0..b.num_rows()).map(|row| b.columns().iter().map(|c| json_cell(c, row)).collect())
            })
            .collect();
        let fields: Vec<serde_json::Value> = batches.first().map_or_else(Vec::new, |b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| spark_field(f.name(), f.data_type(), f.is_nullable()))
                .collect()
        });
        let want_fields = without_metadata(&case["schema"]["fields"]);
        if serde_json::json!(rows) != case["rows"] || serde_json::json!(fields) != want_fields {
            failures.push(format!(
                "{name}: {} {}\n  Spark: {want_fields} {}",
                serde_json::json!(fields),
                serde_json::json!(rows),
                case["rows"]
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
