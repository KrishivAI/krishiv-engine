// SPDX-License-Identifier: Apache-2.0
//! `transformWithState` and `applyInPandasWithState` of a streaming query, started as PySpark's Connect client starts
//! one: the state of each key lives on from batch to batch, in workers of the session's owner.

use super::*;
use krishiv_connect::proto::v4_3::read::{DataSource, ReadType};
use krishiv_connect::proto::v4_3::streaming_query_command::Command as QueryCommand;

/// Four rows a batch, `value` 0, 1, 2 and so on, as the temporary view `ticks` in the session of `token`.
async fn ticks(channel: &Channel, token: &str) {
    let read = relation(RelType::Read(pb::Read {
        is_streaming: true,
        read_type: Some(ReadType::DataSource(DataSource {
            format: Some("rate-micro-batch".to_owned()),
            options: [("rowsPerBatch".to_owned(), "4".to_owned())].into(),
            ..Default::default()
        })),
    }));
    let view = pb::CreateDataFrameViewCommand {
        input: Some(read),
        name: "ticks".to_owned(),
        replace: true,
        ..Default::default()
    };
    execute(
        channel,
        command(CommandType::CreateDataframeView(Box::new(view))),
        token,
    )
    .await
    .expect("a view of a stream");
}

fn command(c: CommandType) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(c),
        }))),
    }
}

/// Starts `input` into the memory table `name`.
async fn start_query(
    channel: &Channel,
    input: pb::Relation,
    name: &str,
    token: &str,
) -> Result<pb::StreamingQueryInstanceId, tonic::Status> {
    let start = pb::WriteStreamOperationStart {
        input: Some(input),
        format: "memory".to_owned(),
        output_mode: "update".to_owned(),
        query_name: name.to_owned(),
        ..Default::default()
    };
    let plan = command(CommandType::WriteStreamOperationStart(Box::new(start)));
    let id = execute(channel, plan, token)
        .await?
        .into_iter()
        .find_map(|r| match r.response_type {
            Some(ResponseType::WriteStreamOperationStartResult(s)) => s.query_id,
            _ => None,
        });
    Ok(id.expect("the id of the query"))
}

/// The rows of the memory table `name` once the query wrote three batches of two keys; the query is then stopped.
async fn three_batches(
    channel: &Channel,
    id: pb::StreamingQueryInstanceId,
    name: &str,
) -> Vec<(i64, i64)> {
    let deadline = Instant::now() + Duration::from_secs(120);
    let rows = loop {
        let table = root(sql_relation(&format!("SELECT k, s FROM {name}")));
        let rows = long_pairs(&execute(channel, table, ADMIN).await.expect("the table"));
        if rows.len() >= 6 {
            break rows;
        }
        let ask = ask(channel, &id, QueryCommand::Exception(true)).await;
        assert!(Instant::now() < deadline, "{name} has {rows:?}: {ask:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    ask(channel, &id, QueryCommand::Stop(true)).await;
    rows
}

async fn ask(
    channel: &Channel,
    id: &pb::StreamingQueryInstanceId,
    asked: QueryCommand,
) -> Vec<pb::ExecutePlanResponse> {
    let plan = command(CommandType::StreamingQueryCommand(Box::new(
        pb::StreamingQueryCommand {
            query_id: Some(id.clone()),
            command: Some(asked),
        },
    )));
    execute(channel, plan, ADMIN)
        .await
        .expect("the query answers")
}

/// The first three sums of each key. After batch `n` the key has seen `2n` values: the even ones add up to
/// `2n * (2n - 1)`, the odd ones to `(2n)^2`. `odd_first` is what the initial state gave key 1.
fn first_sums(rows: &[(i64, i64)], odd_first: i64) {
    let of = |key: i64| {
        let mut sums: Vec<i64> = rows.iter().filter(|r| r.0 == key).map(|r| r.1).collect();
        sums.truncate(3);
        sums
    };
    assert_eq!(of(0), [2, 12, 30], "{rows:?}");
    assert_eq!(of(1), [4, 16, 36].map(|s| s + odd_first), "{rows:?}");
}

const KEYED: &str = "SELECT value % 2 AS k, value AS v FROM ticks";

fn transform_with_state(py: &Path, eval_type: i32) -> pb::Relation {
    let (first, sum, output) = if eval_type < 213 {
        (
            "first['w'].sum()",
            "sum(p['v'].sum() for p in rows)",
            "pd.DataFrame({'k': [key[0]], 's': [self.state.get()[0]]})",
        )
    } else {
        (
            "first.w",
            "sum(r.v for r in rows)",
            "Row(k=key[0], s=self.state.get()[0])",
        )
    };
    let has_first = eval_type % 2 == 0;
    let function = if has_first {
        "transformWithStateWithInitStateUDF"
    } else {
        "transformWithStateUDF"
    };
    let body = summing_processor(function, first, sum, output);
    let f = relation_udf(py, &body, eval_type, &["k", "s"], vec![col("k"), col("v")]);
    let Some(Function::PythonUdf(declared)) = &f.function else {
        unreachable!("a Python function")
    };
    let output_schema = declared.output_type.clone();
    let initial = "SELECT id % 2 AS k, id * 100 AS w FROM range(2)";
    relation(RelType::GroupMap(Box::new(pb::GroupMap {
        input: Some(Box::new(sql_relation(KEYED))),
        grouping_expressions: vec![col("k")],
        func: Some(f),
        output_mode: Some("Update".to_owned()),
        transform_with_state_info: Some(pb::TransformWithStateInfo {
            time_mode: "None".to_owned(),
            event_time_column_name: Some(String::new()),
            output_schema,
        }),
        initial_input: has_first.then(|| Box::new(sql_relation(initial))),
        initial_grouping_expressions: if has_first { vec![col("k")] } else { vec![] },
        ..Default::default()
    })))
}

fn apply_in_pandas_with_state(py: Option<&Path>) -> pb::Relation {
    let body = "import pandas as pd\n\
                def f(key, rows, state):\n\
                \x20   n = state.get[0] if state.exists else 0\n\
                \x20   n += int(sum(p['v'].sum() for p in rows))\n\
                \x20   state.update((n,))\n\
                \x20   yield pd.DataFrame({'k': [key[0]], 's': [n]})";
    let args = vec![col("k"), col("v")];
    let f = match py {
        Some(py) => relation_udf(py, body, 208, &["k", "s"], args),
        None => {
            let mut f = udf(None, "f", body, long(), args);
            if let Some(Function::PythonUdf(p)) = &mut f.function {
                p.eval_type = 208;
            }
            f
        }
    };
    relation(RelType::ApplyInPandasWithState(Box::new(
        pb::ApplyInPandasWithState {
            input: Some(Box::new(sql_relation(KEYED))),
            grouping_expressions: vec![col("k")],
            func: Some(f),
            output_schema: "k long, s long".to_owned(),
            state_schema: "n long".to_owned(),
            output_mode: "Update".to_owned(),
            timeout_conf: "NoTimeout".to_owned(),
        },
    )))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_runs_each_stateful_kind_of_a_stream() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    ticks(&run.channel, ADMIN).await;
    for (eval_type, odd_first) in [(211, 0), (212, 100), (213, 0), (214, 100)] {
        let name = format!("sums_{eval_type}");
        let input = transform_with_state(&py, eval_type);
        let id = start_query(&run.channel, input, &name, ADMIN)
            .await
            .unwrap_or_else(|s| panic!("{eval_type} starts: {s:?}"));
        first_sums(&three_batches(&run.channel, id, &name).await, odd_first);
    }
    let input = apply_in_pandas_with_state(Some(&py));
    let id = start_query(&run.channel, input, "sums_208", ADMIN)
        .await
        .expect("applyInPandasWithState starts");
    first_sums(&three_batches(&run.channel, id, "sums_208").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stateful_stream_is_client_code_and_a_viewer_starts_no_worker() {
    let run = start(None).await;
    ticks(&run.channel, VIEWER).await;
    let input = apply_in_pandas_with_state(None);
    let refused = start_query(&run.channel, input, "denied", VIEWER)
        .await
        .expect_err("a viewer may not run client code");
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    assert_eq!(error_class(&refused), "KRISHIV_INSUFFICIENT_PERMISSIONS");
}
