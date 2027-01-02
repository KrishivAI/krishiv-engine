// SPDX-License-Identifier: Apache-2.0
//! The gRPC side of `krishiv.admin.v1`: the generated tonic service over [`AdminApi`], behind the
//! admin guard, with admin.v1's own status mapping (design §6.4: real status codes and one
//! `google.rpc.ErrorInfo`, not Spark Connect's encoding).

use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use tonic::{Code, Status};

use super::core::Core;
use super::rest::{MAX_BODY, bearer, fresh_request_id, refusal_error};
use super::{
    AdminError, AdminService, AdminServiceServer, Call, CancelQueriesByTagRequest,
    CancelQueriesByTagResponse, CancelQueryRequest, CancelQueryResponse, CheckStatementRequest,
    CheckStatementResponse, DrainRequest, DrainResponse, ErrorKind, GetCapabilitiesRequest,
    GetCapabilitiesResponse, GetConfigRequest, GetConfigResponse, GetDiagnosticBundleRequest,
    GetDiagnosticBundleResponse, GetDrainStatusRequest, GetDrainStatusResponse, GetLoadRequest,
    GetLoadResponse, GetPipelineRequest, GetPipelineResponse, GetPipelineRunRequest,
    GetPipelineRunResponse, GetQueryRequest, GetQueryResponse, GetReadinessRequest,
    GetReadinessResponse, GetResourceGroupConfigRequest, GetResourceGroupConfigResponse,
    GetVersionRequest, GetVersionResponse, KillSessionRequest, KillSessionResponse,
    LiftRevocationRequest, LiftRevocationResponse, ListPartitionAdviceRequest,
    ListPartitionAdviceResponse, ListPipelineRunsRequest, ListPipelineRunsResponse,
    ListPipelinesRequest, ListPipelinesResponse, ListQueriesRequest, ListQueriesResponse,
    ListResourceGroupsRequest, ListResourceGroupsResponse, ListRevocationsRequest,
    ListRevocationsResponse, ListSessionsRequest, ListSessionsResponse, ListStreamsRequest,
    ListStreamsResponse, PausePipelineRequest, PausePipelineResponse, RefreshPipelineRequest,
    RefreshPipelineResponse, ReloadResourceGroupConfigRequest, ReloadResourceGroupConfigResponse,
    ReplaceResourceGroupConfigRequest, ReplaceResourceGroupConfigResponse, ResumePipelineRequest,
    ResumePipelineResponse, ResumeServingRequest, ResumeServingResponse, RevokeCredentialsRequest,
    RevokeCredentialsResponse, RunPipelineRequest, RunPipelineResponse, SetConfigDefaultsRequest,
    SetConfigDefaultsResponse, SetLogLevelRequest, SetLogLevelResponse, StopPipelineRequest,
    StopPipelineResponse, TransferPipelineRequest, TransferPipelineResponse,
    ValidateResourceGroupConfigRequest, ValidateResourceGroupConfigResponse,
};
use super::{GRPC_PREFIX, Privilege, routes};
use crate::guard::{Access, Caller, Guard, GuardRequest, GuardSurface, peer_leaf_of, peer_of};

struct Service {
    core: Arc<Core>,
}

impl Service {
    /// Runs `rpc` for the caller the guard resolved (it put it in the request's extensions).
    async fn run<Req, Resp>(
        &self,
        rpc: &str,
        request: tonic::Request<Req>,
    ) -> Result<tonic::Response<Resp>, Status>
    where
        Req: prost::Message,
        Resp: prost::Message + Default,
    {
        let Some(caller) = request.extensions().get::<Caller>().cloned() else {
            return Err(status_of(&AdminError::internal(
                "the guard resolved no caller",
            )));
        };
        let call = Call {
            caller,
            transport: "grpc",
            request_id: fresh_request_id(),
        };
        let bytes = self
            .core
            .call(rpc, call, &request.get_ref().encode_to_vec(), None)
            .await
            .map_err(|e| status_of(&e))?;
        let response = Resp::decode(bytes.as_slice()).map_err(|e| {
            status_of(&AdminError::internal(format!(
                "a response did not decode: {e}"
            )))
        })?;
        Ok(tonic::Response::new(response))
    }
}

#[tonic::async_trait]
impl AdminService for Service {
    async fn get_version(
        &self,
        request: tonic::Request<GetVersionRequest>,
    ) -> Result<tonic::Response<GetVersionResponse>, Status> {
        self.run("GetVersion", request).await
    }

    async fn get_capabilities(
        &self,
        request: tonic::Request<GetCapabilitiesRequest>,
    ) -> Result<tonic::Response<GetCapabilitiesResponse>, Status> {
        self.run("GetCapabilities", request).await
    }

    async fn list_sessions(
        &self,
        request: tonic::Request<ListSessionsRequest>,
    ) -> Result<tonic::Response<ListSessionsResponse>, Status> {
        self.run("ListSessions", request).await
    }

    async fn kill_session(
        &self,
        request: tonic::Request<KillSessionRequest>,
    ) -> Result<tonic::Response<KillSessionResponse>, Status> {
        self.run("KillSession", request).await
    }

    async fn list_queries(
        &self,
        request: tonic::Request<ListQueriesRequest>,
    ) -> Result<tonic::Response<ListQueriesResponse>, Status> {
        self.run("ListQueries", request).await
    }

    async fn refresh_pipeline(
        &self,
        request: tonic::Request<RefreshPipelineRequest>,
    ) -> Result<tonic::Response<RefreshPipelineResponse>, Status> {
        self.run("RefreshPipeline", request).await
    }

    async fn cancel_query(
        &self,
        request: tonic::Request<CancelQueryRequest>,
    ) -> Result<tonic::Response<CancelQueryResponse>, Status> {
        self.run("CancelQuery", request).await
    }

    async fn cancel_queries_by_tag(
        &self,
        request: tonic::Request<CancelQueriesByTagRequest>,
    ) -> Result<tonic::Response<CancelQueriesByTagResponse>, Status> {
        self.run("CancelQueriesByTag", request).await
    }

    async fn get_readiness(
        &self,
        request: tonic::Request<GetReadinessRequest>,
    ) -> Result<tonic::Response<GetReadinessResponse>, Status> {
        self.run("GetReadiness", request).await
    }

    async fn get_drain_status(
        &self,
        request: tonic::Request<GetDrainStatusRequest>,
    ) -> Result<tonic::Response<GetDrainStatusResponse>, Status> {
        self.run("GetDrainStatus", request).await
    }

    async fn drain(
        &self,
        request: tonic::Request<DrainRequest>,
    ) -> Result<tonic::Response<DrainResponse>, Status> {
        self.run("Drain", request).await
    }

    async fn resume_serving(
        &self,
        request: tonic::Request<ResumeServingRequest>,
    ) -> Result<tonic::Response<ResumeServingResponse>, Status> {
        self.run("ResumeServing", request).await
    }

    async fn list_resource_groups(
        &self,
        request: tonic::Request<ListResourceGroupsRequest>,
    ) -> Result<tonic::Response<ListResourceGroupsResponse>, Status> {
        self.run("ListResourceGroups", request).await
    }

    async fn get_resource_group_config(
        &self,
        request: tonic::Request<GetResourceGroupConfigRequest>,
    ) -> Result<tonic::Response<GetResourceGroupConfigResponse>, Status> {
        self.run("GetResourceGroupConfig", request).await
    }

    async fn validate_resource_group_config(
        &self,
        request: tonic::Request<ValidateResourceGroupConfigRequest>,
    ) -> Result<tonic::Response<ValidateResourceGroupConfigResponse>, Status> {
        self.run("ValidateResourceGroupConfig", request).await
    }

    async fn replace_resource_group_config(
        &self,
        request: tonic::Request<ReplaceResourceGroupConfigRequest>,
    ) -> Result<tonic::Response<ReplaceResourceGroupConfigResponse>, Status> {
        self.run("ReplaceResourceGroupConfig", request).await
    }

    async fn reload_resource_group_config(
        &self,
        request: tonic::Request<ReloadResourceGroupConfigRequest>,
    ) -> Result<tonic::Response<ReloadResourceGroupConfigResponse>, Status> {
        self.run("ReloadResourceGroupConfig", request).await
    }

    async fn get_diagnostic_bundle(
        &self,
        request: tonic::Request<GetDiagnosticBundleRequest>,
    ) -> Result<tonic::Response<GetDiagnosticBundleResponse>, Status> {
        self.run("GetDiagnosticBundle", request).await
    }

    async fn get_config(
        &self,
        request: tonic::Request<GetConfigRequest>,
    ) -> Result<tonic::Response<GetConfigResponse>, Status> {
        self.run("GetConfig", request).await
    }

    async fn set_config_defaults(
        &self,
        request: tonic::Request<SetConfigDefaultsRequest>,
    ) -> Result<tonic::Response<SetConfigDefaultsResponse>, Status> {
        self.run("SetConfigDefaults", request).await
    }

    async fn check_statement(
        &self,
        request: tonic::Request<CheckStatementRequest>,
    ) -> Result<tonic::Response<CheckStatementResponse>, Status> {
        self.run("CheckStatement", request).await
    }

    async fn set_log_level(
        &self,
        request: tonic::Request<SetLogLevelRequest>,
    ) -> Result<tonic::Response<SetLogLevelResponse>, Status> {
        self.run("SetLogLevel", request).await
    }

    async fn revoke_credentials(
        &self,
        request: tonic::Request<RevokeCredentialsRequest>,
    ) -> Result<tonic::Response<RevokeCredentialsResponse>, Status> {
        self.run("RevokeCredentials", request).await
    }

    async fn lift_revocation(
        &self,
        request: tonic::Request<LiftRevocationRequest>,
    ) -> Result<tonic::Response<LiftRevocationResponse>, Status> {
        self.run("LiftRevocation", request).await
    }

    async fn list_revocations(
        &self,
        request: tonic::Request<ListRevocationsRequest>,
    ) -> Result<tonic::Response<ListRevocationsResponse>, Status> {
        self.run("ListRevocations", request).await
    }

    async fn get_load(
        &self,
        request: tonic::Request<GetLoadRequest>,
    ) -> Result<tonic::Response<GetLoadResponse>, Status> {
        self.run("GetLoad", request).await
    }

    async fn list_streams(
        &self,
        request: tonic::Request<ListStreamsRequest>,
    ) -> Result<tonic::Response<ListStreamsResponse>, Status> {
        self.run("ListStreams", request).await
    }

    async fn get_query(
        &self,
        request: tonic::Request<GetQueryRequest>,
    ) -> Result<tonic::Response<GetQueryResponse>, Status> {
        self.run("GetQuery", request).await
    }

    async fn list_partition_advice(
        &self,
        request: tonic::Request<ListPartitionAdviceRequest>,
    ) -> Result<tonic::Response<ListPartitionAdviceResponse>, Status> {
        self.run("ListPartitionAdvice", request).await
    }

    async fn list_pipelines(
        &self,
        request: tonic::Request<ListPipelinesRequest>,
    ) -> Result<tonic::Response<ListPipelinesResponse>, Status> {
        self.run("ListPipelines", request).await
    }

    async fn get_pipeline(
        &self,
        request: tonic::Request<GetPipelineRequest>,
    ) -> Result<tonic::Response<GetPipelineResponse>, Status> {
        self.run("GetPipeline", request).await
    }

    async fn list_pipeline_runs(
        &self,
        request: tonic::Request<ListPipelineRunsRequest>,
    ) -> Result<tonic::Response<ListPipelineRunsResponse>, Status> {
        self.run("ListPipelineRuns", request).await
    }

    async fn get_pipeline_run(
        &self,
        request: tonic::Request<GetPipelineRunRequest>,
    ) -> Result<tonic::Response<GetPipelineRunResponse>, Status> {
        self.run("GetPipelineRun", request).await
    }

    async fn run_pipeline(
        &self,
        request: tonic::Request<RunPipelineRequest>,
    ) -> Result<tonic::Response<RunPipelineResponse>, Status> {
        self.run("RunPipeline", request).await
    }

    async fn stop_pipeline(
        &self,
        request: tonic::Request<StopPipelineRequest>,
    ) -> Result<tonic::Response<StopPipelineResponse>, Status> {
        self.run("StopPipeline", request).await
    }

    async fn pause_pipeline(
        &self,
        request: tonic::Request<PausePipelineRequest>,
    ) -> Result<tonic::Response<PausePipelineResponse>, Status> {
        self.run("PausePipeline", request).await
    }

    async fn resume_pipeline(
        &self,
        request: tonic::Request<ResumePipelineRequest>,
    ) -> Result<tonic::Response<ResumePipelineResponse>, Status> {
        self.run("ResumePipeline", request).await
    }

    async fn transfer_pipeline(
        &self,
        request: tonic::Request<TransferPipelineRequest>,
    ) -> Result<tonic::Response<TransferPipelineResponse>, Status> {
        self.run("TransferPipeline", request).await
    }
}

pub(super) fn router(core: Arc<Core>, guard: Arc<dyn Guard>) -> Router {
    let server = AdminServiceServer::new(Service { core })
        .max_decoding_message_size(MAX_BODY)
        .max_encoding_message_size(MAX_BODY * 16);
    // `route_service`, not tonic's `Routes`: that router carries a catch-all `unimplemented`
    // fallback, which would collide with the UI router's fallback when merged, and would answer
    // every unknown admin path as gRPC instead of 404.
    Router::new()
        .route_service(&format!("{GRPC_PREFIX}{{*rest}}"), server)
        .layer(axum::middleware::from_fn_with_state(guard, authorize))
}

/// The gRPC code of an error kind (design §6.4).
fn code_of(kind: ErrorKind) -> Code {
    match kind {
        ErrorKind::InvalidArgument => Code::InvalidArgument,
        ErrorKind::Unauthenticated => Code::Unauthenticated,
        ErrorKind::PermissionDenied => Code::PermissionDenied,
        ErrorKind::NotFound => Code::NotFound,
        ErrorKind::FailedPrecondition => Code::FailedPrecondition,
        ErrorKind::AlreadyExists => Code::AlreadyExists,
        ErrorKind::ResourceExhausted | ErrorKind::TooManyCalls => Code::ResourceExhausted,
        ErrorKind::Unavailable => Code::Unavailable,
        ErrorKind::Internal => Code::Internal,
    }
}

/// The status of an admin error: its code, the message, and the class as ASCII metadata
/// (`krishiv-error-*`, `krishiv-param-*`). These keys stand in for the `google.rpc.ErrorInfo`
/// detail design section 6.4 specifies, until PR-11a vendors that type; they are preview-only
/// and go away with it.
pub(super) fn status_of(error: &AdminError) -> Status {
    let mut status = Status::new(code_of(error.kind), error.message.clone());
    let meta = status.metadata_mut();
    let mut put = |key: &'static str, value: &str| {
        if let Ok(v) = value.parse() {
            meta.insert(key, v);
        }
    };
    put("krishiv-error-domain", "krishiv.admin.v1");
    put("krishiv-error-reason", error.reason());
    put("krishiv-error-class", &error.error_class);
    put("krishiv-sql-state", &error.sql_state);
    for (name, value) in &error.parameters {
        if let (Ok(key), Ok(v)) = (
            format!("krishiv-param-{}", name.to_ascii_lowercase())
                .parse::<tonic::metadata::MetadataKey<tonic::metadata::Ascii>>(),
            value.parse(),
        ) {
            meta.insert(key, v);
        }
    }
    status
}

/// The guard in front of every gRPC call. A refusal is a trailers-only gRPC response (HTTP 200
/// and `grpc-status`), which is what a gRPC client can read.
async fn authorize(State(guard): State<Arc<dyn Guard>>, req: Request, next: Next) -> Response {
    // What the RPC needs comes from the route table, as on REST (one matrix for both transports);
    // a path with no row is refused, never served.
    let privilege = req
        .uri()
        .path()
        .strip_prefix(GRPC_PREFIX)
        .and_then(|rpc| routes().iter().find(|r| r.rpc == rpc))
        .map(|r| r.privilege);
    let Some(privilege) = privilege else {
        return Status::new(Code::Unimplemented, "unknown method")
            .into_http::<axum::body::Body>()
            .into_response();
    };
    let access = match privilege {
        Privilege::Authenticated => Access::Authenticated,
    };
    let (token, malformed) = bearer(req.headers());
    let request = GuardRequest::new(GuardSurface::Admin, access)
        .with_token(token.as_deref())
        .with_malformed(malformed)
        .with_peer(peer_of(req.extensions()))
        .with_peer_leaf(peer_leaf_of(req.extensions()));
    match guard.authenticate(request).await {
        Ok(caller) => {
            let mut req = req;
            req.extensions_mut().insert(caller);
            next.run(req).await
        }
        Err(refusal) => status_of(&refusal_error(refusal))
            .into_http::<axum::body::Body>()
            .into_response(),
    }
}
