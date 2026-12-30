// SPDX-License-Identifier: Apache-2.0
//! The requests a `foreachBatch` function's remote `DataFrame` sends back to the server.
//!
//! The function runs in a pool worker, which has no network: its Connect calls arrive over the
//! worker's control socket as a method name and the request's bytes, and are served here as the
//! streaming query's own session, with the credential of the client that started the query.

use std::sync::{Arc, Weak};

use futures::StreamExt;
use krishiv_common::error::KrishivError;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::wire::{self, Decoded};
use krishiv_session::stream::OwnThread;
use krishiv_udf_pool::{ForeachRpc, RpcFailure};
use prost::Message;

use crate::execute::{self, InboundTrace, ResponseBudget};
use crate::manager::SessionEntry;
use crate::operation::ExecuteLimits;

/// gRPC status codes of the refusals made here.
const INVALID_ARGUMENT: i32 = 3;
const UNIMPLEMENTED: i32 = 12;
const UNAVAILABLE: i32 = 14;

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
                let mut responses = Box::pin(execute::execute_plan(
                    &entry,
                    &request,
                    &self.limits,
                    &self.budget,
                    &self.inbound,
                ))
                .await
                .map_err(|e| failure(&entry, &e))?;
                let mut out = Vec::new();
                while let Some(response) = responses.next().await {
                    out.push(response.map_err(|s| status_failure(&s))?.encode_to_vec());
                }
                Ok(out)
            }
            "AnalyzePlan" => {
                let request: Decoded<pb::AnalyzePlanRequest> = decode(&entry, bytes)?;
                same_session(&entry, &request.session_id)?;
                let mut options = krishiv_session::QueryOptions::new();
                if let Some((method, credential)) = &self.inbound.credential {
                    options = options.inbound_credential(*method, credential.clone());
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
