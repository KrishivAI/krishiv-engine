// SPDX-License-Identifier: Apache-2.0
//! The pipeline RPCs of [`SessionAdmin`] (design 0.4 pipelines interfaces §4.4): listing pipelines
//! and their runs, starting a run and changing a pipeline's state. Each call opens a session that
//! acts as the caller and asks `Session::pipelines`, which holds every rule (who sees a pipeline,
//! who may change it, what its status is); this file only translates.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_session::auth::{Authenticated, Role, RolePolicy, is_name};
use krishiv_session::pipelines::{
    FlowState, MemberRun, PipelineKey, PipelineStatus, RootState, RunRecord, RunRef, RunRequest,
    RunState, RunTrigger,
};
use krishiv_session::{PolicyVersion, PrincipalKind, Privilege, Session};

use super::page::Page;
use super::session_admin::{SessionAdmin, Who, timestamp};
use super::session_admin_config::admin_error;
use super::{
    AdminError, AdminResult, Call, ErrorKind, GetPipelineRequest, GetPipelineResponse,
    GetPipelineRunRequest, GetPipelineRunResponse, ListPipelineRootsRequest,
    ListPipelineRootsResponse, ListPipelineRunsRequest, ListPipelineRunsResponse,
    ListPipelinesRequest, ListPipelinesResponse, PausePipelineRequest, PausePipelineResponse,
    Pipeline, PipelineMemberRun, PipelineRoot, PipelineRun, PipelineRunFlow, PipelineRunSink,
    PipelineRunWriter, RefreshPipelineRequest, RefreshPipelineResponse, ResumePipelineRequest,
    ResumePipelineResponse, RunPipelineRequest, RunPipelineResponse, StopPipelineRequest,
    StopPipelineResponse, TransferPipelineRequest, TransferPipelineResponse,
};

/// A count, version or slot. A writer token always fits: `RunWriter` and the reader of the roots refuse a higher one.
fn signed(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// A dataset name as the plan and status JSON write it.
fn shown(parts: &[String]) -> String {
    let quoted = parts.iter().map(|p| quote_if_needed(p, NameRule::Spark4));
    quoted.collect::<Vec<_>>().join(".")
}

fn member_message(m: &MemberRun) -> PipelineMemberRun {
    PipelineMemberRun {
        member: shown(&m.member),
        status: m.status.as_str().to_owned(),
        refresh_id: m.refresh_id.clone().unwrap_or_default(),
        error_class: m.error_class.clone().unwrap_or_default(),
        downstream: m.downstream,
    }
}

fn run_message(r: &RunRecord) -> PipelineRun {
    PipelineRun {
        run_id: r.run_id.clone(),
        pipeline_id: r.pipeline_id.clone(),
        version: signed(r.version),
        trigger: r.trigger.as_str().to_owned(),
        triggered_by: r.triggered_by.clone(),
        run_as: r.run_as.clone(),
        started: Some(timestamp(r.started_at)),
        ended: r.ended_at.map(timestamp),
        status: r.status.as_str().to_owned(),
        error_class: r.error_class.clone().unwrap_or_default(),
        sql_state: r.sqlstate.clone().unwrap_or_default(),
        epoch: r.epoch.map(signed),
        members: r.members.iter().map(member_message).collect(),
    }
}

fn flow_message(f: &FlowState) -> PipelineRunFlow {
    let sinks = f.sinks.iter().map(|(id, enforced)| PipelineRunSink {
        sink_id: id.clone(),
        enforced: *enforced,
    });
    PipelineRunFlow {
        flow: f.flow.clone(),
        query_id: f.query_id.clone(),
        checkpoint_root: f.checkpoint_root.clone(),
        start_slot: f.start_slot.map(signed),
        entry: f.entry.as_str().to_owned(),
        checkpoint_enforced: f.checkpoint_enforced,
        sinks: sinks.collect(),
        enforced: f.enforced,
    }
}

fn state_message(s: &RunState) -> GetPipelineRunResponse {
    GetPipelineRunResponse {
        run: Some(run_message(&s.run)),
        writer: s.writer.as_ref().map(|w| PipelineRunWriter {
            token: signed(w.token),
            scope: w.scope.clone(),
            request_id: w.request_id.clone(),
        }),
        flows: s.flows.iter().map(flow_message).collect(),
        enforced: s.enforced,
        ended_by: s.ended_by.map_or("", |by| by.as_str()).to_owned(),
        instance: s.instance.clone(),
        at_work: s.at_work.as_str().to_owned(),
    }
}

fn root_message(r: &RootState) -> PipelineRoot {
    PipelineRoot {
        flow: r.flow.clone(),
        query_id: r.query_id.clone(),
        checkpoint_root: r.checkpoint_root.clone(),
        run_id: r.run_id.clone(),
        newest_slot: r.newest_slot.map(signed),
        max_token: r.max_token.map(signed),
        sealed: r.sealed,
        enforced: r.enforced,
        error_class: r.error_class.clone().unwrap_or_default(),
    }
}

/// The run a request names: by its id, or by its writer's request id with the run id empty or `-`,
/// which stands for it in a REST path.
fn run_ref(request: &GetPipelineRunRequest) -> AdminResult<RunRef> {
    let id = Some(&request.run_id).filter(|id| !matches!(id.as_str(), "" | "-"));
    let by_request = Some(&request.writer_request_id).filter(|id| !id.is_empty());
    match (id, by_request) {
        (Some(id), None) => Ok(RunRef::Id(id.clone())),
        (None, Some(id)) => Ok(RunRef::Request(id.clone())),
        _ => Err(AdminError::invalid_argument(
            "give exactly one of run_id and writer_request_id",
        )),
    }
}

fn pipeline_message(p: &PipelineStatus) -> Pipeline {
    Pipeline {
        pipeline_id: p.pipeline_id.clone(),
        name: p.name.clone(),
        storage: p.storage.clone().unwrap_or_default(),
        owner: p.owner.clone(),
        state: p.state.as_str().to_owned(),
        awaiting_owner: p.awaiting_owner,
        version: signed(p.version),
        graph_fingerprint: p.graph_fingerprint.clone(),
        member_count: i32::try_from(p.members).unwrap_or(i32::MAX),
        // Microseconds in the store, milliseconds on this API.
        updated: Some(timestamp(p.updated_at.div_euclid(1000))),
        last_run: p.last_run.as_ref().map(run_message),
        last_epoch: p.last_epoch.map(signed),
        stale_members: p.stale_members.iter().map(|m| shown(m)).collect(),
    }
}

/// The owner a transfer names. Both parts are required: a guessed kind would give the pipeline to
/// another principal of the same name, and a name no caller can have would leave it without an owner.
fn new_owner(request: &TransferPipelineRequest) -> AdminResult<(PrincipalKind, &str)> {
    let kind = match request.owner_kind.as_str() {
        "user" => PrincipalKind::User,
        "service" => PrincipalKind::Service,
        _ => {
            return Err(AdminError::invalid_argument(
                "ownerKind must be `user` or `service`",
            ));
        }
    };
    let name = request.owner_name.as_str();
    // `is_name` refuses control characters, so no transfer reaches the name that stands for a
    // caller without an identity.
    if !is_name(name) || name.trim() != name {
        return Err(AdminError::invalid_argument(
            "ownerName must name the new owner: at most 256 bytes, without control or invisible \
             characters and without spaces around it",
        ));
    }
    Ok((kind, name))
}

/// The state changes the API offers.
#[derive(Clone, Copy)]
enum Change {
    Stop,
    Pause,
    Resume,
}

impl Change {
    fn rpc(self) -> &'static str {
        match self {
            Self::Stop => "StopPipeline",
            Self::Pause => "PausePipeline",
            Self::Resume => "ResumePipeline",
        }
    }
}

impl SessionAdmin {
    /// A session that acts as the caller. An authenticated caller gets the one the process opens
    /// for it (`with_sessions`), else one under its role alone; a caller without an identity gets
    /// one without a role, which sees no pipeline, and none at all where sessions are admitted.
    async fn session_for(&self, call: &Call, who: &Who) -> AdminResult<Session> {
        let identity = call.caller.identity.as_deref();
        let authenticated = identity.and_then(|i| i.downcast_ref::<Authenticated>());
        if let (Some(a), Some(open)) = (authenticated, self.sessions()) {
            let session = open(a).map_err(|e| admin_error(&e))?;
            if let Some(admit) = self.admission() {
                match admit(a, session.id()).await {
                    // Kept with the session, so the grant renews and an end of access ends it.
                    Ok(Some(guard)) => session.attach_grant(guard),
                    Ok(None) => {}
                    Err(e) => {
                        session.close();
                        return Err(admin_error(&e));
                    }
                }
            }
            return Ok(session);
        }
        if self.admission().is_some() {
            return Err(AdminError::new(
                ErrorKind::PermissionDenied,
                "INSUFFICIENT_PERMISSIONS",
                "42501",
                "This server opens sessions only for authenticated callers.",
            ));
        }
        let role = match authenticated {
            Some(a) => a.role,
            None if who.manage => Some(Role::Admin),
            None => None,
        };
        let base = Session::builder()
            .runtime(self.shared_runtime())
            .build()
            .map_err(|e| admin_error(&e))?;
        let policy = Arc::new(RolePolicy::new(role, Role::Admin, PolicyVersion(0)));
        let (principal, profile) = (who.principal.clone(), base.spark_profile());
        Ok(match authenticated {
            Some(a) if a.no_paths => {
                base.new_no_paths_session_as_with_profile(principal, policy, profile)
            }
            Some(a) if a.read_only => {
                base.new_read_only_session_as_with_profile(principal, policy, profile)
            }
            _ => base.new_session_as_with_profile(principal, policy, profile),
        })
    }

    /// An engine error as the caller sees it. A pipeline the caller may not see answers as one that
    /// does not exist, so for a caller without `Manage` it is written down as the denial it may be.
    fn pipeline_error(
        &self,
        call: &Call,
        who: &Who,
        rpc: &str,
        id: &str,
        e: &KrishivError,
    ) -> AdminError {
        let error = admin_error(e);
        if error.kind == ErrorKind::NotFound && !who.manage {
            return self.denied(call, Privilege::Manage, rpc, "cluster", id, error);
        }
        error
    }

    /// The same for a call that changes something: every failure is in the action log.
    fn change_error(
        &self,
        call: &Call,
        who: &Who,
        rpc: &str,
        id: &str,
        own: bool,
        e: &KrishivError,
    ) -> AdminError {
        let error = self.pipeline_error(call, who, rpc, id, e);
        if error.kind != ErrorKind::NotFound || who.manage {
            self.log(call, rpc, id, own, "failed", &error.error_class);
        }
        error
    }

    pub(super) async fn do_list_pipelines(
        &self,
        call: &Call,
        request: &ListPipelinesRequest,
    ) -> AdminResult<ListPipelinesResponse> {
        let page = Page::parse(request.page_size, &request.page_token, "")?;
        let session = self.session_for(call, &Who::of(call)).await?;
        let rows = session
            .pipelines()
            .list()
            .await
            .map_err(|e| admin_error(&e))?;
        let (rows, next_page_token) = page.apply(rows, |p| (0, p.pipeline_id.clone()), "");
        Ok(ListPipelinesResponse {
            pipelines: rows.iter().map(pipeline_message).collect(),
            next_page_token,
        })
    }

    pub(super) async fn do_get_pipeline(
        &self,
        call: &Call,
        request: &GetPipelineRequest,
    ) -> AdminResult<GetPipelineResponse> {
        let (who, id) = (Who::of(call), &request.pipeline_id);
        let session = self.session_for(call, &who).await?;
        let status = session
            .pipelines()
            .status(&PipelineKey::Id(id.clone()))
            .await
            .map_err(|e| self.pipeline_error(call, &who, "GetPipeline", id, &e))?;
        Ok(GetPipelineResponse {
            pipeline: Some(pipeline_message(&status)),
        })
    }

    /// Every retained run of the pipeline, newest first.
    async fn runs_of(&self, call: &Call, rpc: &str, id: &str) -> AdminResult<Vec<RunRecord>> {
        let who = Who::of(call);
        let session = self.session_for(call, &who).await?;
        session
            .pipelines()
            .runs(&PipelineKey::Id(id.to_owned()), usize::MAX)
            .await
            .map_err(|e| self.pipeline_error(call, &who, rpc, id, &e))
    }

    pub(super) async fn do_list_pipeline_runs(
        &self,
        call: &Call,
        request: &ListPipelineRunsRequest,
    ) -> AdminResult<ListPipelineRunsResponse> {
        let id = &request.pipeline_id;
        // The page token carries the pipeline, so one pipeline's token is refused for another.
        let page = Page::parse(request.page_size, &request.page_token, id)?;
        let runs = self.runs_of(call, "ListPipelineRuns", id).await?;
        // Pages go up by their key: the negated start puts the newest run first.
        let key = |r: &RunRecord| (r.started_at.saturating_neg(), r.run_id.clone());
        let (runs, next_page_token) = page.apply(runs, key, id);
        Ok(ListPipelineRunsResponse {
            runs: runs.iter().map(run_message).collect(),
            next_page_token,
        })
    }

    pub(super) async fn do_get_pipeline_run(
        &self,
        call: &Call,
        request: &GetPipelineRunRequest,
    ) -> AdminResult<GetPipelineRunResponse> {
        const RPC: &str = "GetPipelineRun";
        let (who, id) = (Who::of(call), &request.pipeline_id);
        let run = run_ref(request)?;
        let session = self.session_for(call, &who).await?;
        let state = session
            .pipelines()
            .run_state(&PipelineKey::Id(id.clone()), &run)
            .await
            .map_err(|e| self.pipeline_error(call, &who, RPC, id, &e))?;
        // Not known is an error of its own: an empty answer could be read as "it ended".
        let state = state.ok_or_else(|| {
            let missing = match &run {
                RunRef::Request(id) => format!("The pipeline has no run of the request `{id}`."),
                _ => format!("The pipeline has no run `{}`.", request.run_id),
            };
            AdminError::new(
                ErrorKind::NotFound,
                "KRISHIV_PIPELINE_NOT_FOUND",
                "42704",
                missing,
            )
        })?;
        Ok(state_message(&state))
    }

    pub(super) async fn do_list_pipeline_roots(
        &self,
        call: &Call,
        request: &ListPipelineRootsRequest,
    ) -> AdminResult<ListPipelineRootsResponse> {
        const RPC: &str = "ListPipelineRoots";
        let (who, id) = (Who::of(call), &request.pipeline_id);
        let session = self.session_for(call, &who).await?;
        let roots = session
            .pipelines()
            .roots(&PipelineKey::Id(id.clone()))
            .await
            .map_err(|e| self.pipeline_error(call, &who, RPC, id, &e))?;
        Ok(ListPipelineRootsResponse {
            roots: roots.iter().map(root_message).collect(),
        })
    }

    pub(super) async fn do_run_pipeline(
        &self,
        call: &Call,
        request: &RunPipelineRequest,
    ) -> AdminResult<RunPipelineResponse> {
        const RPC: &str = "RunPipeline";
        let (who, id) = (Who::of(call), &request.pipeline_id);
        let session = self.session_for(call, &who).await?;
        let pipelines = session.pipelines();
        let key = PipelineKey::Id(id.clone());
        let status = pipelines
            .status(&key)
            .await
            .map_err(|e| self.change_error(call, &who, RPC, id, false, &e))?;
        let own = status.owner == who.principal.name;
        let trigger = if own {
            RunTrigger::Manual
        } else {
            RunTrigger::Admin
        };
        let run = pipelines
            .select(
                RunRequest::new(key, trigger),
                request.full_refresh_all,
                &request.refresh,
                &request.full_refresh,
            )
            .map_err(|e| self.change_error(call, &who, RPC, id, own, &e))?;
        // The run goes on without this session's handle: the call answers with its id at once.
        let run_id = pipelines
            .start(run)
            .await
            .map_err(|e| self.change_error(call, &who, RPC, id, own, &e))?;
        self.log(call, RPC, id, own, "ok", "");
        Ok(RunPipelineResponse { run_id })
    }

    /// `RefreshPipeline`: a run of every member, to its end.
    pub(super) async fn do_refresh_pipeline(
        &self,
        call: &Call,
        request: &RefreshPipelineRequest,
    ) -> AdminResult<RefreshPipelineResponse> {
        const RPC: &str = "RefreshPipeline";
        let (who, id) = (Who::of(call), &request.pipeline_id);
        let session = self.session_for(call, &who).await?;
        let pipelines = session.pipelines();
        let key = PipelineKey::Id(id.clone());
        let status = pipelines
            .status(&key)
            .await
            .map_err(|e| self.change_error(call, &who, RPC, id, false, &e))?;
        let own = status.owner == who.principal.name;
        let trigger = if own {
            RunTrigger::Manual
        } else {
            RunTrigger::Admin
        };
        let mut run = RunRequest::new(key, trigger);
        run.full_refresh_all = request.full_refresh;
        let run = pipelines
            .run(run, &mut |_| {})
            .await
            .map_err(|e| self.change_error(call, &who, RPC, id, own, &e))?;
        self.log(call, RPC, id, own, "ok", "");
        Ok(RefreshPipelineResponse { run_id: run.run_id })
    }

    async fn change_pipeline(
        &self,
        call: &Call,
        id: &str,
        change: Change,
    ) -> AdminResult<Option<Pipeline>> {
        let (who, rpc) = (Who::of(call), change.rpc());
        let session = self.session_for(call, &who).await?;
        let pipelines = session.pipelines();
        let key = PipelineKey::Id(id.to_owned());
        let status = match change {
            Change::Stop => pipelines.stop(&key).await,
            Change::Pause => pipelines.pause(&key).await,
            Change::Resume => pipelines.resume(&key).await,
        }
        .map_err(|e| self.change_error(call, &who, rpc, id, false, &e))?;
        let own = status.owner == who.principal.name;
        self.log(call, rpc, id, own, "ok", "");
        Ok(Some(pipeline_message(&status)))
    }

    pub(super) async fn do_stop_pipeline(
        &self,
        call: &Call,
        request: &StopPipelineRequest,
    ) -> AdminResult<StopPipelineResponse> {
        let pipeline = self
            .change_pipeline(call, &request.pipeline_id, Change::Stop)
            .await?;
        Ok(StopPipelineResponse { pipeline })
    }

    pub(super) async fn do_pause_pipeline(
        &self,
        call: &Call,
        request: &PausePipelineRequest,
    ) -> AdminResult<PausePipelineResponse> {
        let pipeline = self
            .change_pipeline(call, &request.pipeline_id, Change::Pause)
            .await?;
        Ok(PausePipelineResponse { pipeline })
    }

    pub(super) async fn do_resume_pipeline(
        &self,
        call: &Call,
        request: &ResumePipelineRequest,
    ) -> AdminResult<ResumePipelineResponse> {
        let pipeline = self
            .change_pipeline(call, &request.pipeline_id, Change::Resume)
            .await?;
        Ok(ResumePipelineResponse { pipeline })
    }

    /// `TransferPipeline`: the engine's own transfer, which asks for `Manage` on the cluster.
    pub(super) async fn do_transfer_pipeline(
        &self,
        call: &Call,
        request: &TransferPipelineRequest,
    ) -> AdminResult<TransferPipelineResponse> {
        const RPC: &str = "TransferPipeline";
        let (who, id) = (Who::of(call), &request.pipeline_id);
        // A call refused before it reaches the pipeline is in the action log too. The record leaves
        // out a refused owner name.
        let refused = |e: AdminError| {
            self.log(call, RPC, id, false, "failed", &e.error_class);
            e
        };
        let (kind, name) = new_owner(request).map_err(refused)?;
        let session = self.session_for(call, &who).await.map_err(refused)?;
        let pipelines = session.pipelines();
        let key = PipelineKey::Id(id.clone());
        // Read before the change: afterwards the pipeline is the new owner's.
        let own = pipelines
            .is_owner(&key)
            .await
            .map_err(|e| self.change_error(call, &who, RPC, id, false, &e))?;
        // The record names the new owner too, as who holds the pipeline is what the call changes.
        let target = format!("{id} to {} {name}", request.owner_kind);
        let status = pipelines
            .transfer(&key, kind, name)
            .await
            .map_err(|e| self.change_error(call, &who, RPC, &target, own, &e))?;
        self.log(call, RPC, &target, own, "ok", "");
        Ok(TransferPipelineResponse {
            pipeline: Some(pipeline_message(&status)),
        })
    }
}
