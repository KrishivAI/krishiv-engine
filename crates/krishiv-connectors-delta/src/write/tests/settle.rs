// SPDX-License-Identifier: Apache-2.0
//! The two halves of a write's commit (P12 of design 0.4-delta-own-commit): one task's message and the messages of
//! three tasks, each read back from its bytes, make the same table in one version.

use std::collections::BTreeMap;

use krishiv_memory::ConsumerHandle;

use super::super::files::{DriverWriter, FileLimits};
use super::super::sink::{DeltaWriteSink, Failure, sink_of, snapshot_plan};
use super::*;
use crate::commit::RetryLimits;
use crate::commit::prepared::PreparedCommit;

type Row = (i64, &'static str, Option<&'static str>);

/// A table partitioned by `p` with the rows 1 (`x`), 2 (`y`) and 3 (NULL).
fn table(properties: &[(&str, &str)]) -> Env {
    let env = Env::new();
    let properties = properties
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect::<BTreeMap<_, _>>();
    let new = NewDeltaTable::new(
        env.engine.clone(),
        &modes_schema(),
        vec!["p".to_owned()],
        properties,
        None,
    )
    .unwrap();
    let seed = rows(&[(1, "a", Some("x")), (2, "b", Some("y")), (3, "c", None)]);
    env.write(&new, WriteMode::Append, seed, &[]).unwrap();
    env
}

fn sink(table: &DeltaTable, mode: WriteMode) -> DeltaWriteSink {
    let mut request = WriteRequest::new(mode, "`t`", modes_schema());
    request.write_id = Some("w-settle".to_owned());
    sink_of(table, &request, RetryLimits::default()).unwrap()
}

/// What a task that writes `values` sends.
fn message(env: &Env, table: &DeltaTable, sink: &DeltaWriteSink, values: &[Row]) -> PreparedCommit {
    let (snapshot, partitions) = (Arc::clone(table.snapshot()), table.partition_columns());
    let written = env.rt.block_on(async {
        let plan = env
            .engine
            .delta_blocking(move |e| {
                snapshot_plan(
                    e,
                    &snapshot,
                    "t",
                    partitions,
                    FileLimits::default(),
                    None,
                    None,
                )
            })
            .await
            .unwrap()
            .unwrap();
        let consumer = ConsumerHandle::register(Arc::clone(&env.query_pool), "a task", None);
        let mut writer = DriverWriter::new(env.engine.clone(), consumer.reservation());
        for batch in rows(values).iter().filter(|b| b.num_rows() > 0) {
            writer.write(&plan, batch).await.unwrap();
        }
        writer.finish(&plan).await.unwrap()
    });
    sink.message(table, written).unwrap()
}

/// Settles one message per entry of `tasks`, each read back from its bytes.
fn settle(env: &Env, mode: WriteMode, tasks: &[&[Row]]) -> bool {
    let table = env.open().unwrap();
    let sink = sink(&table, mode);
    let before = env.latest();
    let messages = tasks
        .iter()
        .map(|values| {
            let message = message(env, &table, &sink, values);
            PreparedCommit::from_bytes(&message.to_bytes().unwrap()).unwrap()
        })
        .collect();
    assert_eq!(env.latest(), before, "a message writes nothing in the log");
    env.rt
        .block_on(sink.settle(&env.engine, &table, messages, Vec::new))
        .map_err(Failure::into_error)
        .unwrap()
}

fn content(env: &Env) -> Vec<(i64, String, Option<String>)> {
    let mut out = Vec::new();
    for b in env.read(&env.open().unwrap()) {
        let id = b.column(0).as_primitive::<Int64Type>();
        let text = |c: usize| arrow_cast::cast(b.column(c), &ArrowType::Utf8).unwrap();
        let (v, p) = (text(1), text(2));
        let (v, p) = (v.as_string::<i32>(), p.as_string::<i32>());
        for i in 0..b.num_rows() {
            let p = p.is_valid(i).then(|| p.value(i).to_owned());
            out.push((id.value(i), v.value(i).to_owned(), p));
        }
    }
    out.sort();
    out
}

/// The commit of `version` without what differs between two runs: the files' number and size.
fn commit(env: &Env, version: u64) -> (Value, serde_json::Map<String, Value>, usize) {
    let log = env.log(version);
    let info = commit_info(&log);
    let mut metrics = info["operationMetrics"].as_object().unwrap().clone();
    let files = metrics.remove("numFiles").unwrap();
    assert_eq!(files, adds(&log).len().to_string());
    metrics.remove("numOutputBytes").unwrap();
    (info["operationParameters"].clone(), metrics, removes(&log))
}

/// Three tasks' rows; the last partition value is empty, which Delta stores as NULL.
const TASKS: [&[Row]; 3] = [
    &[(10, "d", Some("y")), (11, "e", Some("z"))],
    &[(12, "f", Some("y"))],
    &[(13, "g", Some("y")), (14, "h", Some(""))],
];

/// Runs `mode` with `tasks` as one message and as one each, and gives the ids left.
fn same_table(
    properties: &[(&str, &str)],
    mode: &WriteMode,
    tasks: &[&[Row]],
    removed: usize,
) -> Vec<i64> {
    let (one, three) = (table(properties), table(properties));
    let before = one.latest();
    let all = tasks.concat();
    assert!(!settle(&one, mode.clone(), &[&all]));
    assert!(!settle(&three, mode.clone(), tasks));
    assert_eq!((one.latest(), three.latest()), (before + 1, before + 1));
    assert_eq!(content(&one), content(&three));
    let (a, b) = (commit(&one, before + 1), commit(&three, before + 1));
    assert_eq!(a, b);
    assert_eq!(a.2, removed);
    assert_eq!(a.1["numOutputRows"], all.len().to_string());
    if *mode != WriteMode::Append {
        assert_eq!(a.1["numRemovedFiles"], removed.to_string());
    }
    content(&one).into_iter().map(|r| r.0).collect()
}

#[test]
fn three_messages_are_one_append() {
    let ids = same_table(&[], &WriteMode::Append, &TASKS, 0);
    assert_eq!(ids, [1, 2, 3, 10, 11, 12, 13, 14]);
}

#[test]
fn three_messages_are_one_truncate() {
    let ids = same_table(&[], &WriteMode::Truncate, &TASKS, 3);
    assert_eq!(ids, [10, 11, 12, 13, 14]);
}

#[test]
fn three_messages_are_one_replace_where() {
    let tasks: [&[Row]; 3] = [
        &[(10, "d", Some("y"))],
        &[],
        &[(12, "f", Some("y")), (13, "g", Some("y"))],
    ];
    let mode = WriteMode::OverwriteByFilter(eq("p", "y", false));
    let ids = same_table(&[], &mode, &tasks, 1);
    assert_eq!(ids, [1, 3, 10, 12, 13]);
}

/// The partitions to replace come from every message, the NULL one too, by the columns' physical names.
#[test]
fn three_messages_are_one_dynamic_overwrite() {
    let mapped: &[(&str, &str)] = &[("delta.columnMapping.mode", "name")];
    for properties in [&[], mapped] {
        let ids = same_table(properties, &WriteMode::OverwriteDynamic, &TASKS, 2);
        assert_eq!(ids, [1, 10, 11, 12, 13, 14], "{properties:?}");
    }
}

#[test]
fn messages_without_files_commit_only_removes() {
    for (mode, version) in [
        (WriteMode::Append, 0),
        (WriteMode::OverwriteDynamic, 0),
        (WriteMode::Truncate, 1),
    ] {
        let env = table(&[]);
        let before = env.latest();
        assert!(!settle(&env, mode.clone(), &[&[], &[]]));
        assert_eq!(env.latest(), before + version, "{mode:?}");
        let ids: Vec<i64> = content(&env).into_iter().map(|r| r.0).collect();
        let want = if version == 0 { vec![1, 2, 3] } else { vec![] };
        assert_eq!(ids, want, "{mode:?}");
    }
}

/// The same statement settled twice lands once.
#[test]
fn a_statement_settled_again_is_deduplicated() {
    let env = table(&[]);
    let opened = env.open().unwrap();
    let sink = sink(&opened, WriteMode::Truncate);
    let bytes = message(&env, &opened, &sink, TASKS[0]).to_bytes().unwrap();
    let again = || {
        let messages = vec![PreparedCommit::from_bytes(&bytes).unwrap()];
        env.rt
            .block_on(sink.settle(&env.engine, &opened, messages, Vec::new))
            .map_err(Failure::into_error)
            .unwrap()
    };
    let before = env.latest();
    assert!(!again());
    assert!(again());
    assert_eq!(env.latest(), before + 1);
    assert_eq!(ids(&env.read(&env.open().unwrap())), [10, 11]);
}

/// An append of the stream `orders-1` that moves its mark from `mark`'s first offset to its second.
fn marked_sink(table: &DeltaTable, write_id: &str, mark: &str) -> DeltaWriteSink {
    let mut request = WriteRequest::new(WriteMode::Append, "`t`", modes_schema());
    request.write_id = Some(write_id.to_owned());
    request.options.insert(
        krishiv_exec::planner::INGEST_MARK_OPTION.to_owned(),
        format!("orders-1:{mark}"),
    );
    sink_of(table, &request, RetryLimits::default()).unwrap()
}

/// The statement's push-ingest mark is in the one commit of its messages, which carry none, and a
/// mark that moved refuses the commit.
#[test]
fn a_settled_append_moves_its_ingest_mark() {
    let env = table(&[]);
    let opened = env.open().unwrap();
    let settle = |write_id: &str, mark: &str| {
        let sink = marked_sink(&opened, write_id, mark);
        let messages = TASKS[..2]
            .iter()
            .map(|values| message(&env, &opened, &sink, values))
            .collect();
        env.rt
            .block_on(sink.settle(&env.engine, &opened, messages, Vec::new))
            .map_err(Failure::into_error)
    };
    let held = || {
        let table = env.open().unwrap();
        env.rt.block_on(table.ingest_mark("orders-1")).unwrap()
    };
    let before = env.latest();
    settle("w1", ":10").unwrap();
    assert_eq!((env.latest(), held()), (before + 1, Some(10)));
    let fenced = settle("w2", ":5").unwrap_err();
    assert_eq!(fenced.error_class(), ErrorClass::KrishivIngestFenced);
    assert_eq!((env.latest(), held()), (before + 1, Some(10)));
}

/// A marked append without rows makes no commit, so it must not answer as if its mark moved.
#[test]
fn a_marked_append_without_rows_is_refused() {
    let env = table(&[]);
    let opened = env.open().unwrap();
    let sink = marked_sink(&opened, "w1", ":10");
    let messages = vec![message(&env, &opened, &sink, &[])];
    let before = env.latest();
    let refused = env
        .rt
        .block_on(sink.settle(&env.engine, &opened, messages, Vec::new));
    let Err(Failure::NotCommitted(e)) = refused else {
        panic!("an empty marked append was taken for a commit");
    };
    assert!(e.to_string().contains("no commit to hold its mark"), "{e}");
    assert_eq!(env.latest(), before);
}
