// SPDX-License-Identifier: Apache-2.0
//! Streaming over Connect (P4 S20) end to end over a raw tonic client.
#![cfg(feature = "streaming")]
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;

use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::execute_plan_response::ResponseType;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::{ConnectServer, ConnectServerConfig, SessionLimits, SessionManager};
use krishiv_session::Session;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Channel;

const SESSION: &str = "5b1f7c0e-3a52-4f0b-8d6e-1c2a9e4b7d33";

struct Running {
    channel: Channel,
    _stop: oneshot::Sender<()>,
}

async fn start() -> Running {
    let manager = Arc::new(SessionManager::from_base(
        Session::new().expect("session"),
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

async fn collect(
    channel: &Channel,
    plan: pb::Plan,
) -> Result<Vec<pb::ExecutePlanResponse>, tonic::Status> {
    let request = pb::ExecutePlanRequest {
        session_id: SESSION.to_owned(),
        user_context: Some(pb::UserContext {
            user_id: "someone".to_owned(),
            ..Default::default()
        }),
        plan: Some(plan),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let mut stream = grpc
        .server_streaming(
            tonic::Request::new(request),
            tonic::codegen::http::uri::PathAndQuery::from_static(
                "/spark.connect.SparkConnectService/ExecutePlan",
            ),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await?
        .into_inner();
    let mut out = Vec::new();
    while let Some(r) = stream.message().await? {
        out.push(r);
    }
    Ok(out)
}

fn command(c: pb::command::CommandType) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(c),
        }))),
    }
}

/// The result of a command that answers one.
async fn answer(
    channel: &Channel,
    c: pb::command::CommandType,
) -> Result<ResponseType, tonic::Status> {
    let responses = collect(channel, command(c)).await?;
    Ok(responses
        .into_iter()
        .find_map(|r| r.response_type)
        .expect("a result"))
}

fn rate() -> pb::Relation {
    pb::Relation {
        rel_type: Some(RelType::Read(pb::Read {
            is_streaming: true,
            read_type: Some(pb::read::ReadType::DataSource(pb::read::DataSource {
                format: Some("rate".to_owned()),
                ..Default::default()
            })),
        })),
        ..Default::default()
    }
}

async fn query(
    channel: &Channel,
    id: &pb::StreamingQueryInstanceId,
    c: pb::streaming_query_command::Command,
) -> Result<ResponseType, tonic::Status> {
    answer(
        channel,
        pb::command::CommandType::StreamingQueryCommand(Box::new(pb::StreamingQueryCommand {
            query_id: Some(id.clone()),
            command: Some(c),
        })),
    )
    .await
}

#[expect(clippy::panic, reason = "a test helper outside #[test] fns")]
async fn is_active(channel: &Channel, id: &pb::StreamingQueryInstanceId) -> bool {
    use pb::streaming_query_command::Command;
    let ResponseType::StreamingQueryCommandResult(r) = query(channel, id, Command::Status(true))
        .await
        .expect("status")
    else {
        panic!("not a command result");
    };
    let Some(pb::streaming_query_command_result::ResultType::Status(s)) = r.result_type else {
        panic!("not a status");
    };
    s.is_active
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_starts_is_listed_and_stops() {
    use pb::streaming_query_command::Command;
    let run = start().await;
    let start = pb::WriteStreamOperationStart {
        input: Some(rate()),
        format: "noop".to_owned(),
        query_name: "ticks".to_owned(),
        ..Default::default()
    };
    let ResponseType::WriteStreamOperationStartResult(started) = answer(
        &run.channel,
        pb::command::CommandType::WriteStreamOperationStart(Box::new(start)),
    )
    .await
    .expect("start") else {
        panic!("not a start result");
    };
    assert_eq!(started.name, "ticks");
    let id = started.query_id.expect("id");
    assert!(is_active(&run.channel, &id).await);

    let ResponseType::StreamingQueryManagerCommandResult(listed) = answer(
        &run.channel,
        pb::command::CommandType::StreamingQueryManagerCommand(Box::new(
            pb::StreamingQueryManagerCommand {
                command: Some(pb::streaming_query_manager_command::Command::Active(true)),
            },
        )),
    )
    .await
    .expect("active") else {
        panic!("not a manager result");
    };
    let Some(pb::streaming_query_manager_command_result::ResultType::Active(a)) =
        listed.result_type
    else {
        panic!("not a list");
    };
    assert_eq!(a.active_queries.len(), 1);

    let stale = pb::StreamingQueryInstanceId {
        id: id.id.clone(),
        run_id: "another".to_owned(),
    };
    let refused = query(&run.channel, &stale, Command::Stop(true)).await;
    assert!(refused.is_err_and(|e| {
        e.message()
            .contains("CONNECT_INVALID_PLAN.STREAMING_QUERY_RUN_ID_MISMATCH")
    }));

    let unknown = pb::StreamingQueryInstanceId {
        id: "no-such-query".to_owned(),
        run_id: id.run_id.clone(),
    };
    let refused = query(&run.channel, &unknown, Command::Stop(true)).await;
    assert!(refused.is_err_and(|e| {
        e.message()
            .contains("CONNECT_INVALID_PLAN.STREAMING_QUERY_NOT_FOUND")
    }));

    query(&run.channel, &id, Command::Stop(true))
        .await
        .expect("stop");
    assert!(!is_active(&run.channel, &id).await);
}

fn stream_table(name: &str) -> pb::Relation {
    pb::Relation {
        rel_type: Some(RelType::Read(pb::Read {
            is_streaming: true,
            read_type: Some(pb::read::ReadType::NamedTable(pb::read::NamedTable {
                unparsed_identifier: name.to_owned(),
                ..Default::default()
            })),
        })),
        ..Default::default()
    }
}

/// `readStream.table` over a temporary view of a stream; the lookup runs inside the translation, here on a
/// multi-threaded runtime.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_table_starts_a_query() {
    use pb::streaming_query_command::Command;
    let run = start().await;
    let view = pb::CreateDataFrameViewCommand {
        input: Some(rate()),
        name: "ticks_view".to_owned(),
        ..Default::default()
    };
    collect(
        &run.channel,
        command(pb::command::CommandType::CreateDataframeView(Box::new(
            view,
        ))),
    )
    .await
    .expect("view");
    let started = |input| pb::WriteStreamOperationStart {
        input: Some(input),
        format: "noop".to_owned(),
        ..Default::default()
    };
    let ResponseType::WriteStreamOperationStartResult(r) = answer(
        &run.channel,
        pb::command::CommandType::WriteStreamOperationStart(Box::new(started(stream_table(
            "ticks_view",
        )))),
    )
    .await
    .expect("start") else {
        panic!("not a start result");
    };
    let id = r.query_id.expect("id");
    assert!(is_active(&run.channel, &id).await);
    query(&run.channel, &id, Command::Stop(true))
        .await
        .expect("stop");

    let missing = answer(
        &run.channel,
        pb::command::CommandType::WriteStreamOperationStart(Box::new(started(stream_table(
            "nope",
        )))),
    )
    .await;
    assert!(missing.is_err_and(|e| e.message().contains("TABLE_OR_VIEW_NOT_FOUND")));
}
