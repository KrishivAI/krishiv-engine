// SPDX-License-Identifier: Apache-2.0
//! The refusals of `Trigger.Continuous`. Two of them come from a run of Spark 4.2.0
//! (`tests/spark-golden/streaming/errors/`, `tests/fixtures/spark-4.2.0/stream-triggers/`); the others were read in
//! Spark's source at 4.2.0 and 4.3.0.

use std::path::Path;

use futures::executor::block_on;
use krishiv_stream::trigger::StreamTrigger;
use serde_json::Value;

use super::*;
use crate::{DataFrame, DataStreamWriter, JoinType, Session};

const PLAN: &str = "_LEGACY_ERROR_TEMP_3102";
const CLASSLESS: &str = "KRISHIV_STREAM_TRIGGER_UNSUPPORTED";
const PLAN_CHECK: &str = "spark.sql.streaming.unsupportedOperationCheck";

fn vendored(path: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests")
        .join(path);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn session(profile: SparkProfile) -> Session {
    Session::builder().profile(profile).build().unwrap()
}

fn rate(session: &Session) -> DataFrame {
    session.read_stream().format("rate").load().unwrap()
}

fn json(session: &Session, dir: &Path) -> DataFrame {
    let reader = session.read_stream().format("json");
    let reader = reader.schema_ddl("v BIGINT").unwrap();
    reader.load_path(dir.to_str().unwrap()).unwrap()
}

fn continuous(df: &DataFrame, sink: &str) -> DataStreamWriter {
    df.write_stream()
        .format(sink)
        .trigger(StreamTrigger::Continuous { interval_ms: 1000 })
}

/// The error of `start()`.
fn at_start(writer: DataStreamWriter) -> KrishivError {
    match block_on(writer.start()) {
        Ok(_) => panic!("the query started"),
        Err(error) => error,
    }
}

/// The error that the started query ends with.
fn on_the_thread(writer: DataStreamWriter) -> KrishivError {
    block_on(async {
        let query = writer.start().await.unwrap();
        query.await_termination().await.unwrap_err()
    })
}

/// What [`check_plan`] says of `df`: the text in Spark's error.
fn plan_error(df: &DataFrame) -> Option<String> {
    let analysis = block_on(df.analysis()).unwrap();
    let error = check_plan(analysis.analyzed.plan.root()).err()?;
    assert_eq!(error.error_class().name(), PLAN);
    let parameters = error.message_parameters();
    Some(parameters.iter().next().unwrap().1.to_string())
}

fn not_supported(what: &str) -> Option<String> {
    Some(format!("Continuous processing does not support {what}."))
}

#[test]
fn a_file_source_is_refused_at_the_start_as_in_the_golden() {
    let golden = vendored("spark-golden/streaming/errors/spark-4.2.0.json");
    let cases = golden["cases"].as_array().unwrap();
    let case = cases
        .iter()
        .find(|c| c["id"] == "trigger-continuous-file-source")
        .unwrap();
    let observed = &case["observed"];
    let dir = tempfile::tempdir().unwrap();
    let session = session(SparkProfile::V4_2);
    let df = json(&session, dir.path());
    let error = at_start(continuous(&df, "console"));
    assert_eq!(
        error.error_class().name(),
        observed["condition"].as_str().unwrap()
    );
    assert_eq!(error.sql_state(), observed["sqlstate"].as_str());
    assert_eq!(
        plan_error(&df).as_deref(),
        observed["parameters"]["msg"].as_str()
    );
}

#[test]
fn a_plan_runs_projections_and_filters_only() {
    let session = session(SparkProfile::V4_2);
    let df = rate(&session);
    let expr = |text: &str| crate::functions::expr(text).unwrap();
    let count = |df: &DataFrame, key: &str| {
        df.group_by([expr(key)])
            .agg([crate::functions::count_star()])
    };
    let marked = df.with_watermark("timestamp", "10 seconds").unwrap();
    for (what, df, want) in [
        ("source", df.clone(), None),
        (
            "projection and filter",
            df.filter(expr("value > 1"))
                .select_expr(["value + 1 AS v"])
                .unwrap(),
            None,
        ),
        (
            "aggregate",
            count(&df, "value"),
            not_supported("Aggregate operations"),
        ),
        (
            "watermark",
            marked.clone(),
            not_supported("EventTimeWatermark operations"),
        ),
        // The inputs are looked at first.
        (
            "aggregate over a watermark",
            count(&marked, "value"),
            not_supported("EventTimeWatermark operations"),
        ),
        (
            "tumbling window",
            count(&df, "window(timestamp, '10 seconds')"),
            not_supported("Aggregate operations"),
        ),
        (
            "sliding window",
            count(&df, "window(timestamp, '10 seconds', '5 seconds')"),
            not_supported("Expand operations"),
        ),
        (
            "dropDuplicates",
            df.drop_duplicates(["value"]),
            not_supported("Deduplicate operations"),
        ),
        (
            "union",
            df.union(&rate(&session)),
            not_supported("Union operations"),
        ),
        (
            "join",
            df.join_using(&rate(&session), ["value"], JoinType::Inner),
            not_supported("Join operations"),
        ),
        (
            "clock",
            df.select_expr(["value", "current_timestamp() AS now"])
                .unwrap(),
            not_supported("current time operations"),
        ),
        (
            "clock inside a call",
            df.filter(expr("timestamp < now()")),
            not_supported("current time operations"),
        ),
        (
            "unix_timestamp without arguments",
            df.select_expr(["unix_timestamp() AS u"]).unwrap(),
            not_supported("current time operations"),
        ),
        (
            "unix_timestamp of a column",
            df.select_expr(["unix_timestamp(timestamp) AS u"]).unwrap(),
            None,
        ),
    ] {
        assert_eq!(plan_error(&df), want, "{what}");
    }
}

#[test]
fn a_sink_without_continuous_writes_ends_the_started_query_as_in_sparks_run() {
    let run = vendored("fixtures/spark-4.2.0/stream-triggers/triggers.json");
    let want = run["3.continuous_file_sink_query_exception"]
        .as_str()
        .unwrap();
    let session = session(SparkProfile::V4_2);
    let df = rate(&session);
    let out = tempfile::tempdir().unwrap();
    let checkpoint = tempfile::tempdir().unwrap();
    let files = continuous(&df, "json")
        .option("path", out.path().to_str().unwrap())
        .option("checkpointLocation", checkpoint.path().to_str().unwrap());
    let memory = continuous(&df, "memory").query_name("continuous_mem");
    for (what, writer) in [("files", files), ("memory", memory)] {
        let error = on_the_thread(writer);
        assert_eq!(error.error_class().name(), "STREAM_FAILED", "{what}");
        assert!(error.to_string().contains(want), "{what}: {error}");
    }
    assert_eq!(unknown_trigger(1000).error_class().name(), CLASSLESS);
    let written = std::fs::read_dir(checkpoint.path()).unwrap().count();
    assert!(written > 0, "the checkpoint has no query id");
    assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
}

#[test]
fn a_source_that_only_runs_in_batches_ends_the_started_query() {
    let session = session(SparkProfile::V4_2);
    let reader = session.read_stream().format("rate-micro-batch");
    let df = reader.option("rowsPerBatch", "1").load().unwrap();
    let analysis = block_on(df.analysis()).unwrap();
    let root = analysis.analyzed.plan.root();
    let error = refusal(root, "console", 1000).unwrap();
    assert_eq!(error.error_class().name(), "_LEGACY_ERROR_TEMP_2253");
    assert!(error.to_string().contains("rate-micro-batch"), "{error}");
    let ended = on_the_thread(continuous(&df, "console"));
    assert!(ended.to_string().contains("rate-micro-batch"), "{ended}");
}

#[test]
fn without_the_plan_check_a_clock_ends_the_started_query() {
    let session = session(SparkProfile::V4_2);
    let df = rate(&session).select_expr(["now() AS n"]).unwrap();
    let error = at_start(continuous(&df, "console"));
    assert_eq!(error.error_class().name(), PLAN);
    session.conf().set(PLAN_CHECK, "false").unwrap();
    let ended = on_the_thread(continuous(&df, "console"));
    let want = "CurrentTimestamp, Now, CurrentDate and LocalTimestamp not yet supported for continuous processing";
    assert!(ended.to_string().contains(want), "{ended}");
}

#[test]
fn sink_evolution_is_refused_from_4_3_on() {
    const EVOLUTION: &str = "STREAMING_QUERY_EVOLUTION_ERROR.CONTINUOUS_PROCESSING_NOT_SUPPORTED";
    assert!(check_evolution(SparkProfile::V4_2, true).is_ok());
    assert!(check_evolution(SparkProfile::V4_3, false).is_ok());
    let session = session(SparkProfile::V4_3);
    let setting = crate::streaming::SINK_EVOLUTION;
    session.conf().set(setting, "true").unwrap();
    let df = rate(&session);
    let error = at_start(continuous(&df, "console"));
    assert_eq!(error.error_class().name(), EVOLUTION);
    // The plan is looked at first.
    let error = at_start(continuous(&df.drop_duplicates(["value"]), "console"));
    assert_eq!(error.error_class().name(), PLAN);
}

#[test]
fn what_spark_runs_gets_the_engines_own_refusal() {
    let session = session(SparkProfile::V4_2);
    let df = rate(&session);
    let analysis = block_on(df.analysis()).unwrap();
    assert!(refusal(analysis.analyzed.plan.root(), "console", 1000).is_none());
    let error = at_start(continuous(&df, "console"));
    assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
}
