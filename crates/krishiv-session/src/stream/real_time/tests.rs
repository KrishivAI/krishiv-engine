// SPDX-License-Identifier: Apache-2.0
//! The refusals against `tests/spark-golden/streaming/rtm/` (Spark 4.2.0 and 4.3.0).
//!
//! The goldens read Kafka. Here the frames read `rate`, which real-time mode refuses on the query's thread, so the
//! operators and the union are checked on the analyzed plan. The cases that Spark runs over Kafka (`select`,
//! `filter-project`, `stream-static-join`) are checked only for the operators of their plans.

use std::path::Path;

use futures::executor::block_on;
use krishiv_stream::trigger::StreamTrigger;
use serde_json::Value;

use super::*;
use crate::{DataFrame, JoinType};

const VERSIONS: [(SparkProfile, &str); 2] =
    [(SparkProfile::V4_2, "4.2.0"), (SparkProfile::V4_3, "4.3.0")];
const NOT_ALLOWED: &str = "STREAMING_REAL_TIME_MODE.OPERATOR_OR_SINK_NOT_IN_ALLOWLIST";
const OUTPUT_MODE: &str = "STREAMING_REAL_TIME_MODE.OUTPUT_MODE_NOT_SUPPORTED";
const INPUT_STREAM: &str = "STREAMING_REAL_TIME_MODE.INPUT_STREAM_NOT_SUPPORTED";

/// What Spark `version` answered to the case `id`.
fn golden(version: &str, id: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../tests/spark-golden/streaming/rtm/spark-{version}.json"
    ));
    let all: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let case = all["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == id);
    case.unwrap_or_else(|| panic!("no case {id}"))["observed"].clone()
}

fn session(profile: SparkProfile) -> Session {
    Session::builder().profile(profile).build().unwrap()
}

/// The goldens' frame `(k, v, ts)`, over `rate`.
fn stream(session: &Session) -> DataFrame {
    let rate = session.read_stream().format("rate").load().unwrap();
    rate.select_expr([
        "CAST(value AS STRING) k",
        "CAST(value AS STRING) v",
        "timestamp AS ts",
    ])
    .unwrap()
}

fn grouped(df: &DataFrame, keys: &[&str]) -> DataFrame {
    let keys = keys.iter().map(|k| crate::functions::expr(k).unwrap());
    df.group_by(keys).agg([crate::functions::count_star()])
}

fn real_time() -> StreamTrigger {
    StreamTrigger::real_time(5000).unwrap()
}

/// Whether `error` is the one of the golden's `observed`: by its condition and parameters, or by its text where
/// Spark raised it on the query's thread.
fn assert_same(observed: &Value, error: &KrishivError, what: &str) {
    let Some(condition) = observed["condition"].as_str() else {
        let text = observed["message"].as_str().unwrap();
        assert!(
            text.contains(&error.to_string()),
            "{what}: Spark: {text}\ngot: {error}"
        );
        return;
    };
    assert_eq!(error.error_class().name(), condition, "{what}: {error}");
    assert_eq!(error.sql_state(), observed["sqlstate"].as_str(), "{what}");
    let got: BTreeMap<String, String> = error
        .message_parameters()
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect();
    let want: BTreeMap<String, String> =
        serde_json::from_value(observed["parameters"].clone()).unwrap();
    assert_eq!(got, want, "{what}");
}

/// Whether `error`, which ended a started query, quotes the golden's error in full. The goldens hold
/// `query.exception()`, which has the cause without the `STREAM_FAILED` around it.
fn assert_ended_with(observed: &Value, error: &KrishivError, what: &str) {
    assert_eq!(error.error_class().name(), "STREAM_FAILED", "{what}");
    let text = observed["message"].as_str().unwrap();
    assert!(
        error.to_string().contains(text),
        "{what}: Spark: {text}\ngot: {error}"
    );
}

/// The class of the error `error`, or of the one it quotes when it ended a started query.
fn class_of(error: &KrishivError) -> String {
    let text = error.to_string();
    let mut classes = text.split('[').skip(1).filter_map(|t| t.split_once("] "));
    let (first, _) = classes.next().unwrap();
    if first != "STREAM_FAILED" {
        return first.to_owned();
    }
    // `Query [id = .., runId = ..] terminated with exception: [CLASS] ..`
    classes.nth(1).unwrap().0.to_owned()
}

#[test]
fn start_refuses_what_spark_refuses_at_start() {
    for (profile, version) in VERSIONS {
        let session = session(profile);
        let df = stream(&session);
        let windowed = df.with_watermark("ts", "10 seconds").unwrap();
        let writer = |df: &DataFrame, mode: &str| {
            df.write_stream()
                .format("console")
                .output_mode(mode)
                .trigger(real_time())
        };
        for (id, class, writer) in [
            ("output-append", OUTPUT_MODE, writer(&df, "append")),
            (
                "output-complete",
                OUTPUT_MODE,
                writer(&grouped(&df, &["k"]), "complete"),
            ),
            (
                "session-window",
                "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION",
                writer(
                    &grouped(&windowed, &["k", "session_window(ts, '10 seconds')"]),
                    "update",
                ),
            ),
            (
                "sink-foreach-batch",
                NOT_ALLOWED,
                writer(&df, "update").foreach_batch(|_, _| Ok(())),
            ),
            (
                "sink-memory",
                NOT_ALLOWED,
                writer(&df, "update").format("memory").query_name("rtm_mem"),
            ),
        ] {
            let what = format!("{version} {id}");
            let Err(error) = block_on(writer.start()) else {
                panic!("{what}: started");
            };
            assert_same(&golden(version, id), &error, &what);
            assert_eq!(class_of(&error), class, "{what}");
        }
    }
}

#[test]
fn a_source_without_a_real_time_mode_ends_the_started_query() {
    for (profile, version) in VERSIONS {
        let dir = tempfile::tempdir().unwrap();
        let session = session(profile);
        let files = session
            .read_stream()
            .format("json")
            .schema_ddl("v BIGINT")
            .unwrap()
            .load_path(dir.path().to_str().unwrap())
            .unwrap();
        for (id, df) in [("source-rate", stream(&session)), ("source-file", files)] {
            let what = format!("{version} {id}");
            let checkpoint = tempfile::tempdir().unwrap();
            let error = block_on(async {
                let query = df
                    .write_stream()
                    .format("console")
                    .output_mode("update")
                    .option("checkpointLocation", checkpoint.path().to_str().unwrap())
                    .trigger(real_time())
                    .start()
                    .await
                    .unwrap();
                query.await_termination().await.unwrap_err()
            });
            assert_ended_with(&golden(version, id), &error, &what);
            assert_eq!(class_of(&error), INPUT_STREAM, "{what}");
            let written = std::fs::read_dir(checkpoint.path()).unwrap().count();
            assert!(written > 0, "{what}: the checkpoint has no query id");
        }
    }
}

/// The classes Spark names in the text of an operator refusal; none when it ran the query.
fn refused_in(observed: &Value) -> BTreeSet<String> {
    let Some(text) = observed["message"].as_str() else {
        return BTreeSet::new();
    };
    let (_, rest) = text.split_once("The operator(s): ").unwrap();
    let (names, _) = rest.split_once(" not in the operator allowlist").unwrap();
    let names = names
        .strip_suffix(" are")
        .or_else(|| names.strip_suffix(" is"))
        .unwrap();
    names.split(", ").map(str::to_owned).collect()
}

#[test]
fn the_refused_operators_are_those_of_spark() {
    for (profile, version) in VERSIONS {
        let session = session(profile);
        let df = stream(&session);
        let right = stream(&session).select_expr(["k", "v AS v2"]).unwrap();
        let table = session
            .range(0, 1, 1, None)
            .select_expr(["CAST(id AS STRING) k", "1 AS n"])
            .unwrap();
        let windowed = df.with_watermark("ts", "10 seconds").unwrap();
        for (id, df) in [
            ("select", df.select_expr(["v"]).unwrap()),
            (
                "filter-project",
                df.filter(crate::functions::expr("v IS NOT NULL").unwrap())
                    .select_expr(["upper(v)"])
                    .unwrap(),
            ),
            ("aggregation", grouped(&df, &["k"])),
            (
                "window-aggregation",
                grouped(&windowed, &["window(ts, '10 seconds')"]),
            ),
            ("drop-duplicates", df.drop_duplicates(["k"])),
            (
                "stream-stream-join",
                df.join_using(&right, ["k"], JoinType::Inner),
            ),
            (
                "stream-static-join",
                df.join_using(&table, ["k"], JoinType::Inner),
            ),
        ] {
            let analysis = block_on(df.analysis()).unwrap();
            let found = Streams::of(analysis.analyzed.plan.root()).refused_operators(profile);
            if id == "stream-static-join" {
                // Spark runs it as a broadcast join; the engine's own refusal answers.
                assert_eq!(found, None, "{version} {id}");
                continue;
            }
            let found: BTreeSet<String> = found
                .unwrap_or_else(|| panic!("{version} {id}: not certain"))
                .into_iter()
                .map(str::to_owned)
                .collect();
            assert_eq!(found, refused_in(&golden(version, id)), "{version} {id}");
        }
    }
}

#[test]
fn a_union_of_a_frame_with_itself_reads_one_source_twice() {
    for (profile, version) in VERSIONS {
        let session = session(profile);
        let df = stream(&session);
        let refused = |df: DataFrame| {
            let analysis = block_on(df.analysis()).unwrap();
            let streams = Streams::of(analysis.analyzed.plan.root());
            assert_eq!(streams.scans.len(), 2, "{version}");
            identical_sources(&streams.scans, |_| {
                Ok("KafkaV2[Subscribe[gold-s-rtm-union]]".to_owned())
            })
            .unwrap()
        };
        let error = refused(df.union(&df)).expect("the same source twice");
        assert_same(&golden(version, "union"), &error, version);
        assert_eq!(
            error.error_class().name(),
            "STREAMING_REAL_TIME_MODE.IDENTICAL_SOURCES_IN_UNION_NOT_SUPPORTED",
            "{version}"
        );
        // Two loads have their own columns, so they are two sources.
        assert!(refused(df.union(&stream(&session))).is_none(), "{version}");
        // A self-join gives one side new columns.
        let joined = df.join_using(&df, ["k"], JoinType::Inner);
        assert!(refused(joined).is_none(), "{version}");
    }
}

/// Not in the goldens: read in Spark's source (`RealTimeModeAllowlist`, `StreamingQueryManager`).
#[test]
fn the_rules_that_only_sparks_source_shows() {
    let class = |writer: crate::DataStreamWriter| {
        class_of(&block_on(async {
            match writer.start().await {
                Ok(query) => query.await_termination().await.unwrap_err(),
                Err(error) => error,
            }
        }))
    };
    for (profile, version) in VERSIONS {
        let session = session(profile);
        let df = stream(&session);
        let writer = |df: &DataFrame| {
            df.write_stream()
                .format("console")
                .output_mode("update")
                .trigger(real_time())
        };
        let newest = version == "4.3.0";

        // Asynchronous progress is refused at the start before 4.3; then the source is the first thing wrong.
        let got = class(writer(&df).option("asyncProgressTrackingEnabled", "true"));
        let want = if newest {
            INPUT_STREAM
        } else {
            "STREAMING_REAL_TIME_MODE.ASYNC_PROGRESS_TRACKING_NOT_SUPPORTED"
        };
        assert_eq!(got, want, "{version}");

        // A stateful operator below a union is refused at the start from 4.3 on.
        let counts = grouped(&df, &["k"]);
        let got = class(writer(&counts.union(&grouped(&stream(&session), &["k"]))));
        let want = if newest {
            "STREAMING_REAL_TIME_MODE.STATEFUL_OPERATORS_BEFORE_UNION_NOT_SUPPORTED"
        } else {
            INPUT_STREAM
        };
        assert_eq!(got, want, "{version}");

        // The allowlist only warns, so the memory sink gets to the query's thread, where the source comes first.
        session.conf().set(ALLOWLIST_CHECK, "false").unwrap();
        let got = class(writer(&df).format("memory").query_name("rtm_mem"));
        assert_eq!(got, INPUT_STREAM, "{version}");
    }
}

/// Not in the goldens: read in Spark's source (`MicroBatchExecution`). Over Kafka, the one source with a real-time mode.
#[test]
fn a_sink_of_the_old_interface_is_refused_once_the_allowlist_only_warns() {
    let kafka = LogicalPlan::new(PlanNode::StreamScan(StreamScan {
        source: ReadSource::connector("kafka", BTreeMap::new()),
        output: Vec::new(),
    }));
    for (profile, version) in VERSIONS {
        let session = session(profile);
        session.conf().set(ALLOWLIST_CHECK, "false").unwrap();
        let refused = |sink| refusal(&session, &kafka, sink, |_| Ok("KafkaV2".to_owned())).unwrap();
        for (sink, class) in [
            (
                "memory",
                "org.apache.spark.sql.execution.streaming.sources.MemorySink",
            ),
            (
                "foreachBatch",
                "org.apache.spark.sql.execution.streaming.sources.ForeachBatchSink",
            ),
        ] {
            let error = refused(sink).unwrap_or_else(|| panic!("{version} {sink}: runs"));
            assert_eq!(
                error.error_class().name(),
                "STREAMING_REAL_TIME_MODE.SINK_NOT_SUPPORTED",
                "{version} {sink}"
            );
            assert!(error.to_string().contains(class), "{version}: {error}");
        }
        assert!(refused("console").is_none(), "{version}");
    }
}

/// Not in the goldens: read in Spark's source (`StreamingQueryManager`, 4.3).
#[test]
fn settings_that_real_time_mode_cannot_run_with_are_refused_from_4_3_on() {
    let refused = |profile, set: &[(&str, &str)]| {
        let set = set
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        check_conf(profile, &set).err()
    };
    let wrong = [
        (CHECKPOINT_FORMAT, "1"),
        (PROVIDER_CLASS, "a.b.C"),
        (SORT_BEFORE_REPARTITION, "true"),
    ];
    assert!(refused(SparkProfile::V4_2, &wrong).is_none());
    let error = refused(SparkProfile::V4_3, &wrong).unwrap();
    assert_eq!(
        error.error_class().name(),
        "STREAMING_REAL_TIME_MODE.SQL_CONFIGURATION_NOT_SUPPORTED"
    );
    let text = error.to_string();
    let reasons = format!(
        "1. {CHECKPOINT_FORMAT} must be 2 or above; 2. {PROVIDER_CLASS} must be {ROCKSDB_PROVIDER}; \
         3. {SORT_BEFORE_REPARTITION} must be false"
    );
    assert!(text.contains(&reasons), "{text}");
    let fits = [
        (CHECKPOINT_FORMAT, "2"),
        (PROVIDER_CLASS, ROCKSDB_PROVIDER),
        (SORT_BEFORE_REPARTITION, "false"),
    ];
    assert!(refused(SparkProfile::V4_3, &fits).is_none());
    assert!(refused(SparkProfile::V4_3, &[]).is_none());
    let allowed = [(CHECKPOINT_FORMAT, "1"), (ALLOW_CHECKPOINT_V1, "true")];
    assert!(refused(SparkProfile::V4_3, &allowed).is_none());

    // The writer asks it, before it looks at the output mode.
    let session = session(SparkProfile::V4_3);
    session.conf().set(SORT_BEFORE_REPARTITION, "true").unwrap();
    let writer = stream(&session).write_stream().format("console");
    let error = block_on(writer.trigger(real_time()).start()).err().unwrap();
    assert_eq!(
        error.error_class().name(),
        "STREAMING_REAL_TIME_MODE.SQL_CONFIGURATION_NOT_SUPPORTED"
    );
}

/// Not in the goldens: read in Spark's source (`StreamingQueryManager`, `AsyncProgressTrackingMicroBatchExecution`).
#[test]
fn asynchronous_progress_has_its_own_refusals_from_4_3_on() {
    const INTERVAL: &str =
        "STREAMING_REAL_TIME_MODE.ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_NON_ZERO";
    const EVOLUTION: &str = "STREAMING_QUERY_EVOLUTION_ERROR.ASYNC_PROGRESS_TRACKING_NOT_SUPPORTED";
    let check = |session: &Session, df: &DataFrame, sink: &str, evolution, set: &[(&str, &str)]| {
        let analysis = block_on(df.analysis()).unwrap();
        let options = set
            .iter()
            .map(|(k, v)| ((*k).to_owned(), OptionValue::Plain((*v).to_owned())))
            .collect();
        let root = analysis.analyzed.plan.root();
        check_async_use(session, root, sink, evolution, &options)
            .err()
            .map(|e| (e.error_class().name().to_owned(), e.to_string()))
    };
    let class = |found: Option<(String, String)>| found.map(|(name, _)| name);
    let interval = [(ASYNC_INTERVAL, "1000")];

    let session = session(SparkProfile::V4_3);
    let df = stream(&session);
    let counts = grouped(&df, &["k"]);
    assert_eq!(check(&session, &df, "console", false, &[]), None);
    let zero = [(ASYNC_INTERVAL, "0")];
    assert_eq!(check(&session, &df, "console", false, &zero), None);
    for bad in ["1000", "soon"] {
        let got = check(&session, &df, "console", false, &[(ASYNC_INTERVAL, bad)]);
        assert_eq!(class(got).as_deref(), Some(INTERVAL), "{bad}");
    }
    // Sink evolution is looked at before the interval.
    let got = check(&session, &df, "console", true, &interval);
    assert_eq!(class(got).as_deref(), Some(EVOLUTION));

    let (name, text) = check(&session, &df, "foreachBatch", false, &[]).unwrap();
    assert_eq!(name, "KRISHIV_STREAM_TRIGGER_UNSUPPORTED");
    assert!(
        text.contains("Sink ForeachBatchSink does not support async progress tracking"),
        "{text}"
    );
    let any_sink = [(ASYNC_ANY_SINK, "true")];
    assert_eq!(check(&session, &df, "foreachBatch", false, &any_sink), None);

    // A query with state uses it only when asked to, and one without state does not when told not to.
    assert_eq!(check(&session, &counts, "console", true, &interval), None);
    let asked = [(ASYNC_PROGRESS, "true"), (ASYNC_INTERVAL, "1000")];
    let got = check(&session, &counts, "console", false, &asked);
    assert_eq!(class(got).as_deref(), Some(INTERVAL));
    let off = [(ASYNC_PROGRESS, "false"), (ASYNC_INTERVAL, "1000")];
    assert_eq!(check(&session, &df, "console", true, &off), None);
    session.conf().set(ASYNC_BY_DEFAULT, "false").unwrap();
    assert_eq!(check(&session, &df, "console", true, &interval), None);

    let older = self::session(SparkProfile::V4_2);
    let df = stream(&older);
    assert_eq!(check(&older, &df, "foreachBatch", true, &interval), None);

    // The writer asks it in `start()`.
    session.conf().set(ASYNC_BY_DEFAULT, "true").unwrap();
    let writer = stream(&session).write_stream().format("console");
    let writer = writer.output_mode("update").option(ASYNC_INTERVAL, "1000");
    let error = block_on(writer.trigger(real_time()).start()).err().unwrap();
    assert_eq!(error.error_class().name(), INTERVAL);
}
