// SPDX-License-Identifier: Apache-2.0
//! The requests a `foreachBatch` function's remote `DataFrame` sends back to the server.
//!
//! The function runs in a pool worker, which has no network: its Connect calls arrive over the
//! worker's control socket as a method name and the request's bytes, and are served here as the
//! streaming query's own session, with the credential of the client that started the query.

use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::StreamExt;
use krishiv_common::error::KrishivError;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::wire::{self, Decoded};
use krishiv_session::stream::OwnThread;
use krishiv_udf_pool::{ForeachRpc, RpcFailure};
use prost::Message;

use crate::execute::{self, InboundTrace, ResponseBudget, ResponseStream};
use crate::manager::SessionEntry;
use crate::operation::{ExecuteLimits, Operation};

/// gRPC status codes of the refusals made here.
const INVALID_ARGUMENT: i32 = 3;
const RESOURCE_EXHAUSTED: i32 = 8;
const UNIMPLEMENTED: i32 = 12;
const UNAVAILABLE: i32 = 14;

/// The part of the server's response budget one answer may take. An answer is held whole, up to
/// three times at once (the responses, the pool's copy and the file the worker reads), and the
/// operation holds some of the budget too.
const BUDGET_SHARE: usize = 4;

/// What serves the calls of one streaming query's `foreachBatch` function.
#[derive(Clone)]
pub(crate) struct Loopback {
    /// Weak: the session holds the query, which holds this.
    pub(crate) entry: Weak<SessionEntry>,
    pub(crate) limits: ExecuteLimits,
    pub(crate) budget: ResponseBudget,
    pub(crate) inbound: InboundTrace,
    pub(crate) runtime: tokio::runtime::Handle,
    /// The query's mark, so that its function cannot wait for it from the thread of a call.
    pub(crate) own: OwnThread,
}

impl Loopback {
    /// The function the pool calls for each request. It blocks, so it must run off the runtime's
    /// threads.
    #[expect(
        clippy::disallowed_methods,
        reason = "runs on the UDF pool's own thread for the function's task, never on a compute worker"
    )]
    pub(crate) fn into_rpc(self) -> ForeachRpc {
        Arc::new(move |method, request| {
            let _own = self.own.enter();
            self.runtime.block_on(self.serve(method, request))
        })
    }

    async fn serve(&self, method: &str, bytes: &[u8]) -> Result<Vec<Vec<u8>>, RpcFailure> {
        let entry = self
            .entry
            .upgrade()
            .ok_or_else(|| refusal(UNAVAILABLE, "the session has ended"))?;
        match method {
            "ExecutePlan" => {
                let request: Decoded<pb::ExecutePlanRequest> = decode(&entry, bytes)?;
                same_session(&entry, &request.session_id)?;
                // A stream that reaches one of these limits ends without an error and without its
                // last rows, for the client to reattach. Nothing can reattach to this answer.
                let limits = ExecuteLimits {
                    sender_max_stream_duration: Duration::ZERO,
                    sender_max_stream_size: 0,
                    ..self.limits.clone()
                };
                let (responses, created) = Box::pin(execute::start_plan(
                    &entry,
                    &request,
                    &limits,
                    &self.budget,
                    &self.inbound,
                ))
                .await
                .map_err(|e| failure(&entry, &e))?;
                self.whole_answer(&entry, responses, created).await
            }
            "AnalyzePlan" => {
                let request: Decoded<pb::AnalyzePlanRequest> = decode(&entry, bytes)?;
                same_session(&entry, &request.session_id)?;
                let mut options = krishiv_session::QueryOptions::new();
                if let Some(caller) = &self.inbound.caller {
                    options = options
                        .inbound_credential(caller.method, caller.credential.clone())
                        .platform_tags(caller.platform_tags.clone());
                }
                let response = Box::pin(crate::analyze::analyze_plan(
                    &entry,
                    &request,
                    &self.limits,
                    &options,
                ))
                .await
                .map_err(|e| failure(&entry, &e))?;
                Ok(vec![response.encode_to_vec()])
            }
            "Config" => {
                let request: Decoded<pb::ConfigRequest> = decode(&entry, bytes)?;
                same_session(&entry, &request.session_id)?;
                let response = crate::config::config(&entry, &request)
                    .await
                    .map_err(|e| failure(&entry, &e))?;
                Ok(vec![response.encode_to_vec()])
            }
            // Nothing is kept for reattach here: the whole response stream is returned at once.
            "ReleaseExecute" => Ok(Vec::new()),
            other => Err(refusal(
                UNIMPLEMENTED,
                &format!("{other} is not supported inside a foreachBatch function"),
            )),
        }
    }

    /// Every response of an operation, encoded, within the call's share of the response budget. It
    /// never waits for the budget: the operation holds a part of it until this returns. `created` is
    /// the operation if this call started it; one it only attached to is left to its owner.
    async fn whole_answer(
        &self,
        entry: &SessionEntry,
        mut responses: ResponseStream,
        created: Option<Arc<Operation>>,
    ) -> Result<Vec<Vec<u8>>, RpcFailure> {
        let limit = self.budget.cap() / BUDGET_SHARE;
        let mut held = 0_usize;
        let mut out = Vec::new();
        let answer = loop {
            let response = match responses.next().await {
                None => break Ok(out),
                Some(Err(status)) => break Err(status_failure(&status)),
                Some(Ok(response)) => response,
            };
            held = held.saturating_add(response.encoded_len());
            if held > limit {
                break Err(refusal(
                    RESOURCE_EXHAUSTED,
                    &format!(
                        "the result of a query inside a foreachBatch function is over {limit} \
                         bytes, a quarter of krishiv.connect.maxResponseBytes: collect fewer rows, \
                         or write them from the DataFrame"
                    ),
                ));
            }
            out.push(response.encode_to_vec());
        };
        // Nothing is kept for reattach, so a reattachable operation ends here too, and its query with
        // it. Dropping the stream ends any other.
        drop(responses);
        if let Some(op) = created {
            entry.operations().close_and_remove(&op);
        }
        answer
    }
}

fn decode<M: wire::Request>(entry: &SessionEntry, bytes: &[u8]) -> Result<Decoded<M>, RpcFailure> {
    wire::decode_request(bytes).map_err(|e| failure(entry, &e))
}

/// The function's requests carry the id of the session they were made for; any other is refused.
fn same_session(entry: &SessionEntry, session_id: &str) -> Result<(), RpcFailure> {
    if session_id == entry.client_session_id() {
        Ok(())
    } else {
        Err(refusal(
            INVALID_ARGUMENT,
            "the request names another session",
        ))
    }
}

fn failure(entry: &SessionEntry, error: &KrishivError) -> RpcFailure {
    status_failure(&entry.errors().status(error))
}

fn status_failure(status: &tonic::Status) -> RpcFailure {
    RpcFailure {
        code: i32::from(status.code()),
        message: status.message().to_owned(),
        details: status.details().to_vec(),
    }
}

fn refusal(code: i32, message: &str) -> RpcFailure {
    RpcFailure {
        code,
        message: message.to_owned(),
        details: Vec::new(),
    }
}

#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "the tests block on their runtime"
)]
mod tests {
    use krishiv_common::principal::Principal;
    use krishiv_connect::proto::v4_3::execute_plan_request::RequestOption as ReqOpt;
    use krishiv_connect::proto::v4_3::execute_plan_request::request_option::RequestOption;
    use krishiv_session::Session;
    use krishiv_session::auth::{Authenticated, Method};

    use super::*;
    use crate::{SessionLimits, SessionManager};

    const SESSION: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d10";

    const OPERATION: &str = "2b1f6c0e-94d7-4c55-8a53-6f0d6e3c1a42";

    /// `spark.range(rows).collect()`.
    fn range(rows: i64, reattachable: bool, operation_id: Option<&str>) -> Vec<u8> {
        pb::ExecutePlanRequest {
            operation_id: operation_id.map(str::to_owned),
            session_id: SESSION.to_owned(),
            plan: Some(pb::Plan {
                op_type: Some(pb::plan::OpType::Root(Box::new(pb::Relation {
                    rel_type: Some(pb::relation::RelType::Range(pb::Range {
                        end: rows,
                        step: 1,
                        ..Default::default()
                    })),
                    ..Default::default()
                }))),
            }),
            request_options: vec![ReqOpt {
                request_option: Some(RequestOption::ReattachOptions(pb::ReattachOptions {
                    reattachable,
                })),
            }],
            ..Default::default()
        }
        .encode_to_vec()
    }

    fn session() -> (SessionManager, Arc<SessionEntry>) {
        let manager =
            SessionManager::from_base(Session::new().expect("session"), SessionLimits::default());
        let caller = Authenticated::new(Principal::local_user(), None, Method::None);
        let entry = manager
            .get_or_create(&caller, SESSION, None, "u")
            .expect("session");
        (manager, entry)
    }

    fn loopback(entry: &Arc<SessionEntry>, limits: ExecuteLimits) -> Loopback {
        Loopback {
            entry: Arc::downgrade(entry),
            budget: ResponseBudget::new(limits.max_response_bytes),
            limits,
            inbound: InboundTrace::default(),
            runtime: tokio::runtime::Handle::current(),
            own: OwnThread::default(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_stream_limits_of_a_reattachable_client_do_not_cut_an_answer_short() {
        let (_manager, entry) = session();
        // Either limit ends a client's stream at its first wait.
        let loopback = loopback(
            &entry,
            ExecuteLimits {
                sender_max_stream_duration: Duration::from_nanos(1),
                sender_max_stream_size: 1,
                ..ExecuteLimits::default()
            },
        );
        let answer = loopback
            .serve("ExecutePlan", &range(100_000, true, None))
            .await
            .expect("a whole answer");
        let last = answer.last().expect("a response").as_slice();
        let last = pb::ExecutePlanResponse::decode(last).expect("a response");
        assert!(
            matches!(
                last.response_type,
                Some(pb::execute_plan_response::ResponseType::ResultComplete(_))
            ),
            "the answer ends before its result is complete"
        );
        assert!(entry.operations().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_operation_another_caller_started_is_not_closed() {
        let (_manager, entry) = session();
        let loopback = loopback(&entry, ExecuteLimits::default());
        let bytes = range(10, true, Some(OPERATION));
        let request: Decoded<pb::ExecutePlanRequest> =
            decode(&entry, &bytes).unwrap_or_else(|e| panic!("{}", e.message));
        let _theirs = execute::execute_plan(
            &entry,
            &request,
            &loopback.limits,
            &loopback.budget,
            &loopback.inbound,
        )
        .await
        .expect("the other caller's query");
        let theirs = entry.operations().get(OPERATION).expect("live");

        let answer = loopback
            .serve("ExecutePlan", &bytes)
            .await
            .expect("the same query's answer");
        assert!(!answer.is_empty());
        let still = entry.operations().get(OPERATION).expect("still live");
        assert!(Arc::ptr_eq(&theirs, &still));
        assert!(!still.is_cancelled());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_over_its_share_of_the_budget_is_refused_and_the_next_call_works() {
        let (_manager, entry) = session();
        let limits = ExecuteLimits {
            ahead_bytes: 64 * 1024,
            retry_buffer_size: 64 * 1024,
            max_batch_size: 16 * 1024,
            max_response_bytes: 256 * 1024,
            ..ExecuteLimits::default()
        };
        let loopback = loopback(&entry, limits);
        let budget = loopback.budget.clone();
        for reattachable in [false, true] {
            // 8 MB of rows: far over the 64 KiB the call may take, and over the whole budget.
            let refused = loopback
                .serve("ExecutePlan", &range(1_000_000, reattachable, None))
                .await
                .expect_err("over the limit");
            assert_eq!(refused.code, RESOURCE_EXHAUSTED, "{}", refused.message);
            assert!(
                refused.message.contains("krishiv.connect.maxResponseBytes"),
                "{}",
                refused.message
            );
            assert!(entry.operations().is_empty(), "the operation is stopped");

            let answer = loopback
                .serve("ExecutePlan", &range(10, reattachable, None))
                .await
                .expect("a small answer after a refused one");
            assert!(!answer.is_empty());
            assert!(
                entry.operations().is_empty(),
                "nothing is kept for reattach"
            );
        }
        tokio::time::timeout(Duration::from_secs(30), async {
            while budget.available() < budget.cap() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("every operation gives its budget back");
    }
}
