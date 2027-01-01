// SPDX-License-Identifier: Apache-2.0
//! Resident memory across create, run, release cycles (F-33, design
//! P3-T001 §8). Ignored: it runs nightly, in release, in a process of its own.
#![cfg(target_os = "linux")]
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;

use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::plan::OpType;
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect_server::{ConnectServer, ConnectServerConfig, SessionLimits, SessionManager};
use krishiv_session::Session;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Channel;

const WARM_UP: u64 = 100;
const CYCLES: u64 = 1_000;
const MAX_GROWTH_KIB: u64 = 20 * 1024;

/// `VmRSS` of this process, which holds the server and its client.
fn rss_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("status");
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.trim().strip_suffix(" kB"))
        .and_then(|value| value.parse().ok())
        .expect("VmRSS")
}

fn path(rpc: &str) -> tonic::codegen::http::uri::PathAndQuery {
    format!("/spark.connect.SparkConnectService/{rpc}")
        .parse()
        .expect("path")
}

/// A new session runs `range(100)` to its end and is released.
async fn cycle(channel: &Channel, n: u64) {
    let session_id = format!("00000000-0000-4000-8000-{n:012x}");
    let user_context = Some(pb::UserContext {
        user_id: "someone".to_owned(),
        ..Default::default()
    });
    let range = pb::Relation {
        common: None,
        rel_type: Some(RelType::Range(pb::Range {
            start: Some(0),
            end: 100,
            step: 1,
            num_partitions: Some(1),
        })),
    };
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let mut responses = grpc
        .server_streaming(
            tonic::Request::new(pb::ExecutePlanRequest {
                session_id: session_id.clone(),
                user_context: user_context.clone(),
                plan: Some(pb::Plan {
                    op_type: Some(OpType::Root(Box::new(range))),
                }),
                ..Default::default()
            }),
            path("ExecutePlan"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await
        .expect("execute")
        .into_inner();
    let mut rows = 0;
    while let Some(response) = responses.message().await.expect("response") {
        if let Some(pb::execute_plan_response::ResponseType::ArrowBatch(batch)) =
            response.response_type
        {
            rows += batch.row_count;
        }
    }
    assert_eq!(rows, 100);
    grpc.ready().await.expect("ready");
    let _: tonic::Response<pb::ReleaseSessionResponse> = grpc
        .unary(
            tonic::Request::new(pb::ReleaseSessionRequest {
                session_id,
                user_context,
                ..Default::default()
            }),
            path("ReleaseSession"),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .expect("release");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "RSS over 1,100 cycles: nightly.yml runs it in release"]
#[expect(
    clippy::disallowed_methods,
    reason = "the test macro blocks on its runtime"
)]
async fn released_sessions_do_not_grow_resident_memory() {
    let manager =
        SessionManager::from_base(Session::new().expect("session"), SessionLimits::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = ConnectServer::new(Arc::new(manager), ConnectServerConfig::default());
    let (_stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(server.serve(listener, async {
        let _ = stopped.await;
    }));
    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");

    for n in 0..WARM_UP {
        cycle(&channel, n).await;
    }
    let before = rss_kib();
    for n in WARM_UP..WARM_UP + CYCLES {
        cycle(&channel, n).await;
    }
    let growth = rss_kib().saturating_sub(before);
    assert!(
        growth < MAX_GROWTH_KIB,
        "RSS grew {growth} KiB over {CYCLES} cycles"
    );
}
