// SPDX-License-Identifier: Apache-2.0
//! The pipeline operations of [`SessionAdmin`] (design 0.4 pipelines interfaces §4.4): pause,
//! resume and refresh. Each runs in a session of the caller, so the engine's own ownership,
//! `MANAGE` and read-only checks decide, as they do for `ALTER PIPELINE`.

use std::sync::Arc;

use krishiv_common::principal::Principal;
use krishiv_plan::analyzer::{AccessPolicy, PolicyVersion};
use krishiv_session::Session;
use krishiv_session::auth::{Authenticated, Role, RolePolicy};
use krishiv_session::pipelines::{LifecycleState, PipelineKey, RunRequest, RunTrigger};

use crate::session_source::CallerSessions;

use super::session_admin::{SessionAdmin, Who};
use super::session_admin_config::admin_error;
use super::{
    AdminResult, Call, PipelineStateResponse, RefreshPipelineRequest, RefreshPipelineResponse,
};

impl SessionAdmin {
    /// Runs the pipeline operations of an authenticated caller in the session `factory` builds for
    /// it, with the server's path confinement and permission providers. Without it the role
    /// alone decides.
    #[must_use]
    pub fn with_caller_sessions(mut self, factory: Arc<CallerSessions>) -> Self {
        self.caller_sessions = Some(factory);
        self
    }

    /// The session of the caller of `call`.
    fn caller_session(&self, call: &Call) -> AdminResult<(Session, Principal)> {
        let who = Who::of(call);
        let authenticated = call
            .caller
            .identity
            .as_ref()
            .and_then(|i| i.downcast_ref::<Authenticated>());
        let session = match (authenticated, &self.caller_sessions) {
            (Some(a), Some(factory)) => factory(a),
            _ => {
                let role =
                    authenticated.map_or_else(|| who.manage.then_some(Role::Admin), |a| a.role);
                let policy: Arc<dyn AccessPolicy> =
                    Arc::new(RolePolicy::new(role, Role::Admin, PolicyVersion(0)));
                Session::builder()
                    .runtime(self.shared_runtime())
                    .build()
                    .map(|base| {
                        let principal = who.principal.clone();
                        if authenticated.is_some_and(|a| a.read_only) {
                            let profile = base.spark_profile();
                            base.new_read_only_session_as_with_profile(principal, policy, profile)
                        } else {
                            base.new_session_as(principal, policy)
                        }
                    })
            }
        };
        let session = session.map_err(|e| admin_error(&e))?;
        Ok((session, who.principal))
    }

    /// `PausePipeline` and `ResumePipeline`.
    pub(super) async fn change_pipeline(
        &self,
        call: &Call,
        rpc: &str,
        pipeline: String,
        resume: bool,
    ) -> AdminResult<PipelineStateResponse> {
        let (session, caller) = self.caller_session(call)?;
        let key = PipelineKey::Id(pipeline.clone());
        let pipelines = session.pipelines();
        let changed = if resume {
            pipelines.resume(&key).await
        } else {
            pipelines.pause(&key).await
        };
        match changed {
            Ok(status) => {
                self.log(call, rpc, &pipeline, status.owner == caller.name, "ok", "");
                let state = match status.state {
                    LifecycleState::Paused => "paused",
                    LifecycleState::Stopped => "stopped",
                    _ => "active",
                };
                Ok(PipelineStateResponse {
                    state: state.to_owned(),
                })
            }
            Err(e) => {
                let error = admin_error(&e);
                self.log(call, rpc, &pipeline, false, "failed", &error.error_class);
                Err(error)
            }
        }
    }

    /// `RefreshPipeline`: a run of every member, to its end.
    pub(super) async fn run_pipeline(
        &self,
        call: &Call,
        request: RefreshPipelineRequest,
    ) -> AdminResult<RefreshPipelineResponse> {
        let rpc = "RefreshPipeline";
        let (session, caller) = self.caller_session(call)?;
        let pipeline = request.pipeline;
        let key = PipelineKey::Id(pipeline.clone());
        let pipelines = session.pipelines();
        let mut own = false;
        let ran = match pipelines.status(&key).await {
            Ok(status) => {
                own = status.owner == caller.name;
                let trigger = if own {
                    RunTrigger::Manual
                } else {
                    RunTrigger::Admin
                };
                let mut run = RunRequest::new(key, trigger);
                run.full_refresh_all = request.full_refresh;
                pipelines.run(run, &mut |_| {}).await
            }
            Err(e) => Err(e),
        };
        match ran {
            Ok(run) => {
                self.log(call, rpc, &pipeline, own, "ok", "");
                Ok(RefreshPipelineResponse { run_id: run.run_id })
            }
            Err(e) => {
                let error = admin_error(&e);
                self.log(call, rpc, &pipeline, own, "failed", &error.error_class);
                Err(error)
            }
        }
    }
}
