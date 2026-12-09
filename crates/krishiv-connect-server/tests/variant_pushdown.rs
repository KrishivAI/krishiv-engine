// SPDX-License-Identifier: Apache-2.0
//! Variant reads pushed into a Parquet scan (VS1a, design 0.4-VS1 §3) through Spark Connect: a
//! `spark.sql()` query over Spark-written variant files returns the same rows with
//! `spark.sql.variant.pushVariantIntoScan` set over `Config` on and off, and `AnalyzePlan`'s
//! explain shows the scan's request only when it is on.
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::analyze_plan_request::{self as areq, Analyze};
use krishiv_connect::proto::v4_3::analyze_plan_response::Result as AResult;
use krishiv_connect::proto::v4_3::config_request::{self as creq, Operation};
use krishiv_connect::proto::v4_3::execute_plan_response::ResponseType;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::{ConnectServer, ConnectServerConfig, SessionLimits, SessionManager};
use krishiv_session::Session;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Channel;

const SESSION: &str = "5a1c2e3f-4b6d-4e8f-9a0b-1c2d3e4f5a6b";
const KEY: &str = "spark.sql.variant.pushVariantIntoScan";
/// Spark-written layouts: unshredded and shredded (`tests/fixtures/parquet/variant`).
const FILES: &[&str] = &["unshredded", "shredded", "shredded-nested"];
const QUERY: &str = "SELECT to_json(named_struct('id', id, \
     'a', try_variant_get(v, '$.a', 'bigint'), 'b', try_variant_get(v, '$.b', 'string'))) \
     FROM t WHERE try_variant_get(v, '$.a', 'bigint') > 1 OR v IS NULL ORDER BY id";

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

/// `spark.sql(query)` as a root relation.
fn sql(query: &str) -> pb::Plan {
    pb::Plan {
        op_type: Some(OpType::Root(Box::new(pb::Relation {
            common: None,
            rel_type: Some(RelType::Sql(pb::Sql {
                query: query.to_owned(),
                ..Default::default()
            })),
        }))),
    }
}

/// `spark.sql(text)` of a command (DDL), as the client sends it.
fn command(text: &str) -> pb::Plan {
    #[expect(deprecated, reason = "the field every client version sends")]
    let command = pb::SqlCommand {
        sql: text.to_owned(),
        ..Default::default()
    };
    pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(pb::command::CommandType::SqlCommand(Box::new(command))),
        }))),
    }
}

fn user() -> Option<pb::UserContext> {
    Some(pb::UserContext {
        user_id: "someone".to_owned(),
        ..Default::default()
    })
}

async fn unary<Req, Resp>(run: &Running, method: &str, request: Req) -> Resp
where
    Req: prost::Message + Send + Sync + 'static,
    Resp: prost::Message + Default + Send + Sync + 'static,
{
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    grpc.unary(
        tonic::Request::new(request),
        format!("/spark.connect.SparkConnectService/{method}")
            .parse()
            .expect("path"),
        tonic_prost::ProstCodec::<Req, Resp>::default(),
    )
    .await
    .expect(method)
    .into_inner()
}

/// `spark.conf.set(KEY, value)`.
async fn set(run: &Running, value: bool) {
    let request = pb::ConfigRequest {
        session_id: SESSION.to_owned(),
        user_context: user(),
        operation: Some(Operation {
            op_type: Some(creq::operation::OpType::Set(creq::Set {
                pairs: vec![pb::KeyValue {
                    key: KEY.to_owned(),
                    value: Some(value.to_string()),
                }],
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    let _: pb::ConfigResponse = unary(run, "Config", request).await;
}

/// `df.explain()`: the physical plan.
async fn explain(run: &Running, query: &str) -> String {
    let request = pb::AnalyzePlanRequest {
        session_id: SESSION.to_owned(),
        user_context: user(),
        analyze: Some(Analyze::Explain(Box::new(areq::Explain {
            plan: Some(sql(query)),
            explain_mode: areq::explain::ExplainMode::Simple as i32,
        }))),
        ..Default::default()
    };
    let response: pb::AnalyzePlanResponse = unary(run, "AnalyzePlan", request).await;
    match response.result {
        Some(AResult::Explain(e)) => e.explain_string,
        other => panic!("explain: {other:?}"),
    }
}

/// Runs `query`; its one string column, in order (`None` for a null).
async fn texts(run: &Running, query: &str) -> Vec<Option<String>> {
    texts_of(run, sql(query)).await
}

async fn texts_of(run: &Running, plan: pb::Plan) -> Vec<Option<String>> {
    let request = pb::ExecutePlanRequest {
        session_id: SESSION.to_owned(),
        user_context: user(),
        plan: Some(plan),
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
        .await
        .expect("execute")
        .into_inner();
    let mut out = Vec::new();
    while let Some(response) = stream.message().await.expect("response") {
        if let Some(ResponseType::ArrowBatch(batch)) = response.response_type {
            let batches: Vec<RecordBatch> = arrow_ipc::reader::StreamReader::try_new(
                std::io::Cursor::new(batch.data.to_vec()),
                None,
            )
            .expect("ipc")
            .collect::<Result<_, _>>()
            .expect("batches");
            // A command (the view) answers no rows here.
            for b in batches.into_iter().filter(|b| b.num_rows() > 0) {
                let c = b.column(0);
                assert_eq!(c.data_type(), &DataType::Utf8);
                let a = c.as_string::<i32>();
                out.extend((0..a.len()).map(|i| (!a.is_null(i)).then(|| a.value(i).to_owned())));
            }
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushed_variant_reads_return_the_same_rows_over_connect() {
    let run = start().await;
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/parquet/variant");
    for name in FILES {
        let path = dir.join(format!("{name}.parquet"));
        let view = format!(
            "CREATE OR REPLACE TEMP VIEW t USING parquet OPTIONS (path '{}')",
            path.display()
        );
        let _ = texts_of(&run, command(&view)).await;

        set(&run, false).await;
        let off = texts(&run, QUERY).await;
        let plan = explain(&run, QUERY).await;
        assert!(!plan.contains("VariantRequests"), "{name}: {plan}");

        set(&run, true).await;
        let on = texts(&run, QUERY).await;
        let plan = explain(&run, QUERY).await;
        assert!(plan.contains("VariantRequests: [v: "), "{name}: {plan}");

        assert!(!off.is_empty(), "{name}");
        assert_eq!(on, off, "{name}");
    }
}
