// SPDX-License-Identifier: Apache-2.0
//! A pipeline's runs and lifecycle in the catalog (M4 design §7): each method is one write under the catalog's lock,
//! so a run that starts and a pause, stop or transfer never both win.

use std::sync::Arc;

use std::collections::{BTreeMap, BTreeSet, HashSet};

use super::super::record::{DefFp, OwnerIdentity};
#[cfg(any(test, feature = "streaming"))]
use super::super::run_record::FlowRun;
use super::super::run_record::{EndedBy, MemberOutcome, RunError, RunRecord, Selections};
use super::super::{DatasetName, FirstSent, RunStatus, RunWriter};
use super::PipelineImage;
use super::{MAX_DROPPED_REQUESTS, PipelineCatalog, PipelineRow, PipelineState};

/// Why the catalog refused to start a run or change a pipeline's state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LifecycleRefused {
    /// No pipeline has this id.
    NotFound,
    /// The pipeline is paused or stopped.
    NotActive(PipelineState),
    /// The pipeline waits for its new owner to resume it.
    AwaitingOwner,
    /// These members' client code was set by someone other than the new owner.
    ForeignCode(Vec<DatasetName>),
    /// The request id was already used for a start of this pipeline with another writer token.
    RequestInUse(String),
    /// The request id was already used for a start of this pipeline, which the history dropped.
    RequestExpired(String),
    /// The request deployed a graph, and the pipeline is at this newer version now.
    Redeployed(u64),
}

/// A change of a pipeline's state asked for by a caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StateChange {
    /// New runs are refused; a running one finishes.
    Pause,
    /// New runs are refused and the open ones are cancelled.
    Stop,
    /// Runs are allowed again.
    Resume,
}

/// How a run ended.
#[derive(Debug, Clone)]
pub(crate) struct RunEnd {
    pub(crate) status: RunStatus,
    pub(crate) error: Option<RunError>,
    pub(crate) epoch: Option<u64>,
    pub(crate) at: i64,
}

impl PipelineRow {
    /// Whether a run may start now.
    pub(crate) fn admits_run(&self) -> Result<(), LifecycleRefused> {
        if self.awaiting_owner.is_some() {
            return Err(LifecycleRefused::AwaitingOwner);
        }
        match self.state {
            PipelineState::Active => Ok(()),
            state => Err(LifecycleRefused::NotActive(state)),
        }
    }
}

impl PipelineCatalog {
    /// Adds `run` as queued, or joins it to the run that already waits: a pipeline has at most one queued run
    /// per writer. A request id that started a run before gets that run, whatever its state; one that deployed a
    /// graph gets a run only while that graph is the current one. Returns the id of the run that will do the work.
    pub(crate) fn queue_run(
        &mut self,
        mut run: RunRecord,
        keep: usize,
        waited: impl Fn(&str) -> bool,
    ) -> Result<String, LifecycleRefused> {
        let row = self
            .row(&run.pipeline_id)
            .ok_or(LifecycleRefused::NotFound)?;
        if let Some(writer) = &run.writer
            && let Some(repeated) = self.run_of_request(&run.pipeline_id, writer)?
        {
            return Ok(repeated.run_id.clone());
        }
        self.check_version(&run.pipeline_id, run.writer.as_ref())?;
        row.admits_run()?;
        run.version = row.current_version;
        run.run_as = row.owner.clone();
        run.status = RunStatus::Queued;
        let members = self.member_names(&run.pipeline_id, run.version);
        let pipeline = self
            .pipeline_mut(&run.pipeline_id)
            .ok_or(LifecycleRefused::NotFound)?;
        let runs = &mut pipeline.runs;
        if let Some(waiting) = runs.iter_mut().find(|other| {
            other.status == RunStatus::Queued
                && other.instance == run.instance
                && other.writer == run.writer
                && other.continuous == run.continuous
        }) {
            waiting.selections = joined(&waiting.selections, &run.selections, &members);
            return Ok(waiting.run_id.clone());
        }
        let (run_id, pipeline_id) = (run.run_id.clone(), run.pipeline_id.clone());
        runs.push(run);
        // The newest run of each flow names the checkpoint the flow goes on from.
        let mut flows = HashSet::new();
        let mut newest = HashSet::new();
        for run in runs.iter().rev() {
            for flow in &run.flows {
                if flows.insert(flow.flow.clone()) {
                    newest.insert(run.run_id.clone());
                }
            }
        }
        // The newest `keep` stay; an open run, one a caller still waits for, or the newest of a flow is never
        // dropped.
        let mut excess = runs.len().saturating_sub(keep);
        let mut dropped = Vec::new();
        runs.retain(|run| {
            let drop = excess > 0
                && !run.is_open()
                && !waited(&run.run_id)
                && !newest.contains(&run.run_id);
            excess -= usize::from(drop);
            if drop {
                dropped.extend(run.writer.as_ref().map(|by| by.request_id.clone()));
            }
            !drop
        });
        self.drop_requests(&pipeline_id, dropped);
        Ok(run_id)
    }

    /// Keeps the request ids `dropped` as used; the oldest over the limit are forgotten, and counted.
    fn drop_requests(&mut self, pipeline_id: &str, dropped: Vec<String>) {
        if dropped.is_empty() {
            return;
        }
        let Some(pipeline) = self.pipeline_mut(pipeline_id) else {
            return;
        };
        let requests = &mut pipeline.dropped_requests;
        for request in dropped {
            if !requests.contains(&request) {
                requests.push_back(request);
            }
        }
        let excess = requests.len().saturating_sub(MAX_DROPPED_REQUESTS);
        if excess == 0 {
            return;
        }
        let forgotten: Vec<String> = requests.drain(..excess).collect();
        pipeline.forgotten_requests += excess as u64;
        let named = pipeline.named_requests();
        let still_named: Vec<String> = forgotten
            .into_iter()
            .filter(|request| named.contains(request.as_str()))
            .collect();
        pipeline.forgotten_but_named.extend(still_named);
    }

    /// Keeps the requests of `writers`, whose deploys the catalog just gave up, as used: their graphs must not replace
    /// a newer one. A request that still has a run or a kept version is found by that.
    pub(crate) fn drop_starts(
        &mut self,
        pipeline_id: &str,
        writers: impl IntoIterator<Item = RunWriter>,
    ) {
        let lost = writers
            .into_iter()
            .filter(|writer| {
                matches!(self.run_of_request(pipeline_id, writer), Ok(None))
                    && matches!(self.version_of_request(pipeline_id, writer), Ok(None))
            })
            .map(|writer| writer.request_id)
            .collect();
        // Before the ids just lost are added: one that was forgotten already is not among them.
        if let Some(pipeline) = self.pipeline_mut(pipeline_id) {
            let mut ids = std::mem::take(&mut pipeline.forgotten_but_named);
            let named = pipeline.named_requests();
            ids.retain(|id| named.contains(id.as_str()));
            pipeline.forgotten_but_named = ids;
        }
        self.drop_requests(pipeline_id, lost);
    }

    /// How many request ids the pipeline ever dropped, and how many of these, the oldest, it forgot. A request first
    /// used when it had dropped `n` may be forgotten only once more than `n` are.
    pub(crate) fn requests_dropped(&self, pipeline_id: &str) -> (u64, u64) {
        self.pipeline(pipeline_id).map_or((0, 0), |pipeline| {
            let forgotten = pipeline.forgotten_requests;
            let kept = pipeline.dropped_requests.len() as u64;
            (forgotten + kept, forgotten)
        })
    }

    /// Turns a queued run into the running one, at the version and owner of this moment. `Ok(None)` when the run no
    /// longer waits: another trigger ran it, or a stop cancelled it. A run whose request deployed a graph is cancelled
    /// and refused when another graph replaced that one while it waited.
    pub(crate) fn start_run(
        &mut self,
        pipeline_id: &str,
        run_id: &str,
        now: i64,
    ) -> Result<Option<RunRecord>, LifecycleRefused> {
        let row = self.row(pipeline_id).ok_or(LifecycleRefused::NotFound)?;
        let (version, owner) = (row.current_version, row.owner.clone());
        let admitted = row.admits_run().and_then(|()| {
            let run = self.run(pipeline_id, run_id);
            let Some(writer) = run.and_then(|run| run.writer.as_ref()) else {
                return Ok(());
            };
            match self.version_of_request(pipeline_id, writer)? {
                Some(deployed) if deployed != version => Err(LifecycleRefused::Redeployed(version)),
                _ => Ok(()),
            }
        });
        let Some(run) = self
            .run_mut(pipeline_id, run_id)
            .filter(|run| run.status == RunStatus::Queued)
        else {
            return Ok(None);
        };
        if let Err(refused) = admitted {
            run.status = RunStatus::Cancelled;
            run.ended_at = Some(now);
            run.ended_by = Some(EndedBy::Run);
            return Err(refused);
        }
        run.status = RunStatus::Running;
        run.version = version;
        run.run_as = owner;
        run.started_at = now;
        Ok(Some(run.clone()))
    }

    /// Whether a running run may go on to its next member: it still runs as the owner of an unstopped pipeline,
    /// no stop asked it to end (a later resume does not take that back), and nobody closed its record. A continuous run,
    /// which has no end of its own, also makes way for a waiting run with a newer writer.
    pub(crate) fn run_may_continue(&self, run: &RunRecord) -> bool {
        self.still_wanted(run) && self.is_running(&run.pipeline_id, &run.run_id)
    }

    /// Whether nothing but its own end keeps the run from going on: no stop, no new owner, no newer writer.
    pub(crate) fn still_wanted(&self, run: &RunRecord) -> bool {
        self.row(&run.pipeline_id).is_some_and(|row| {
            row.owner == run.run_as
                && row.awaiting_owner.is_none()
                && row.state != PipelineState::Stopped
        }) && !self.stopping.contains(&run.run_id)
            && !(run.continuous && self.newer_writer_waits(run))
    }

    fn newer_writer_waits(&self, run: &RunRecord) -> bool {
        let token = |run: &RunRecord| run.writer.as_ref().map(|writer| writer.token);
        self.runs_of(&run.pipeline_id)
            .iter()
            .any(|other| other.status == RunStatus::Queued && token(other) > token(run))
    }

    /// Whether the run began and has not ended.
    pub(crate) fn is_running(&self, pipeline_id: &str, run_id: &str) -> bool {
        self.run(pipeline_id, run_id)
            .is_some_and(|run| run.status == RunStatus::Running)
    }

    /// Records a streaming flow of a run in place of what the run said of it before. A closed run takes it too: its
    /// start may have written an entry. `false` when the run no longer runs, so the flow must not go on.
    #[cfg(any(test, feature = "streaming"))]
    pub(crate) fn record_flow(&mut self, pipeline_id: &str, run_id: &str, flow: FlowRun) -> bool {
        let Some(run) = self.run_mut(pipeline_id, run_id) else {
            return false;
        };
        match run.flows.iter_mut().find(|other| other.flow == flow.flow) {
            Some(other) => *other = flow,
            None => run.flows.push(flow),
        }
        run.status == RunStatus::Running
    }

    /// What the newest run that came to a flow says of it.
    #[cfg(any(test, feature = "streaming"))]
    pub(crate) fn newest_flow(&self, pipeline_id: &str, flow: &str) -> Option<&FlowRun> {
        let runs = &self.pipelines.get(pipeline_id)?.runs;
        runs.iter()
            .rev()
            .find_map(|run| run.flows.iter().find(|found| found.flow == flow))
    }

    /// Says of a run that ended by itself whether its work is over too. A run another process closed stays so.
    pub(crate) fn show_end(&mut self, pipeline_id: &str, run_id: &str, over: bool) {
        if let Some(run) = self
            .run_mut(pipeline_id, run_id)
            .filter(|run| !run.is_open() && run.ended_by != Some(EndedBy::Abandoned))
        {
            run.ended_by = over.then_some(EndedBy::Run);
        }
    }

    /// Records what became of one member of a running run, once: a run refreshes a member one time.
    pub(crate) fn record_member(
        &mut self,
        pipeline_id: &str,
        run_id: &str,
        outcome: MemberOutcome,
    ) {
        if let Some(run) = self
            .run_mut(pipeline_id, run_id)
            .filter(|run| run.status == RunStatus::Running)
        {
            if run.members.iter().all(|done| done.member != outcome.member) {
                run.members.push(outcome);
            }
        }
    }

    /// Writes a run's end if its record is still open; `false` when something else closed it first. An end with an
    /// epoch puts every member back in step.
    pub(crate) fn finish_run(&mut self, pipeline_id: &str, run_id: &str, end: RunEnd) -> bool {
        let Some(pipeline) = self.pipeline_mut(pipeline_id) else {
            return false;
        };
        let Some(run) = pipeline
            .runs
            .iter_mut()
            .find(|run| run.run_id == run_id && run.is_open())
        else {
            return false;
        };
        run.status = end.status;
        run.error = end.error;
        run.epoch = end.epoch;
        run.ended_at = Some(end.at);
        run.ended_by = Some(EndedBy::Run);
        if let Some(epoch) = end.epoch {
            pipeline.epoch = Some(epoch);
            pipeline.out_of_step.clear();
        }
        self.stopping.remove(run_id);
        true
    }

    /// The servers that open runs name.
    pub(crate) fn instances_at_work(&self) -> BTreeSet<String> {
        self.pipelines
            .values()
            .flat_map(|pipeline| &pipeline.runs)
            .filter(|run| run.is_open())
            .map(|run| run.instance.clone())
            .collect()
    }

    /// Asks every running run to end at its next member. Its record stays as it is.
    pub(crate) fn stop_runs(&mut self) {
        let running = self
            .pipelines
            .values()
            .flat_map(|pipeline| &pipeline.runs)
            .filter(|run| run.status == RunStatus::Running)
            .map(|run| run.run_id.clone());
        self.stopping.extend(running);
    }

    /// Fails the open runs `instance` left behind, and returns how many there were. The caller has evidence that the
    /// instance is gone: its own restart, or its absence from the registry; a run's age is none.
    ///
    /// A run that was running may have refreshed a member and not said so. `reached` gives the members it may have
    /// refreshed; those the pipeline still has are out of step until the next epoch.
    pub(crate) fn abandon_runs(
        &mut self,
        instance: &str,
        error: impl Fn(&PipelineImage, &RunRecord) -> RunError,
        reached: impl Fn(&PipelineImage, &RunRecord) -> BTreeSet<DatasetName>,
        now: i64,
    ) -> usize {
        let mut abandoned = 0;
        let left = |run: &RunRecord| run.is_open() && run.instance == instance;
        for pipeline in self.pipelines.values_mut() {
            if !pipeline.runs.iter().any(left) {
                continue;
            }
            let before = Arc::clone(pipeline);
            let pipeline = Arc::make_mut(pipeline);
            for run in pipeline.runs.iter_mut().filter(|run| left(run)) {
                if run.status == RunStatus::Running {
                    let mut reached = reached(&before, run);
                    reached.retain(|member| before.still_has(member, run.version));
                    pipeline.out_of_step.append(&mut reached);
                }
                run.error = Some(error(&before, run));
                run.status = RunStatus::Failed;
                run.ended_at = Some(now);
                run.ended_by = Some(EndedBy::Abandoned);
                self.stopping.remove(&run.run_id);
                abandoned += 1;
            }
        }
        abandoned
    }

    /// Changes a pipeline's state for `caller`. After a transfer only the new owner's resume makes it active, and that
    /// same write ends the wait.
    pub(crate) fn change_state(
        &mut self,
        pipeline_id: &str,
        caller: &OwnerIdentity,
        change: StateChange,
        foreign_code: impl FnOnce(&super::PipelineDeployment, &OwnerIdentity) -> Vec<DatasetName>,
        now: i64,
    ) -> Result<(), LifecycleRefused> {
        let pipeline = self
            .pipelines
            .get_mut(pipeline_id)
            .map(Arc::make_mut)
            .ok_or(LifecycleRefused::NotFound)?;
        let row = &mut pipeline.row;
        match change {
            // A stopped pipeline stays stopped: a pause would only loosen it.
            StateChange::Pause if row.state == PipelineState::Stopped => {}
            StateChange::Pause => row.state = PipelineState::Paused,
            StateChange::Stop => {
                row.state = PipelineState::Stopped;
                halt_runs(&mut pipeline.runs, &mut self.stopping, now);
            }
            StateChange::Resume => {
                if let Some(awaited) = &row.awaiting_owner {
                    if awaited != caller {
                        return Err(LifecycleRefused::AwaitingOwner);
                    }
                    let current = pipeline.deployments.get(&row.current_version);
                    let foreign = current
                        .map(|current| foreign_code(current, caller))
                        .unwrap_or_default();
                    if !foreign.is_empty() {
                        return Err(LifecycleRefused::ForeignCode(foreign));
                    }
                }
                row.awaiting_owner = None;
                row.state = PipelineState::Active;
            }
        }
        Ok(())
    }

    /// Accepts the transfer that waits for `caller`, for the run that `writer` is about to queue in the same write. A
    /// request whose own graph is not the current one any more gets no run, so it accepts nothing either.
    pub(crate) fn accept_transfer(
        &mut self,
        pipeline_id: &str,
        caller: &OwnerIdentity,
        writer: Option<&RunWriter>,
        foreign_code: impl FnOnce(&super::PipelineDeployment, &OwnerIdentity) -> Vec<DatasetName>,
        now: i64,
    ) -> Result<(), LifecycleRefused> {
        self.check_version(pipeline_id, writer)?;
        self.change_state(pipeline_id, caller, StateChange::Resume, foreign_code, now)
    }

    /// Refuses a request of `writer` that deployed a graph which is not the pipeline's current one any more.
    pub(crate) fn check_version(
        &self,
        pipeline_id: &str,
        writer: Option<&RunWriter>,
    ) -> Result<(), LifecycleRefused> {
        let current = self.row(pipeline_id).ok_or(LifecycleRefused::NotFound)?;
        let current = current.current_version;
        match writer {
            Some(writer) => match self.version_of_request(pipeline_id, writer)? {
                Some(version) if version != current => Err(LifecycleRefused::Redeployed(current)),
                _ => Ok(()),
            },
            None => Ok(()),
        }
    }

    /// Gives a pipeline to `to` in one write: a new version that records the owner, the pipeline
    /// stopped, and `to` awaited. The owner it already has changes nothing.
    pub(crate) fn transfer(
        &mut self,
        pipeline_id: &str,
        to: OwnerIdentity,
        by: &OwnerIdentity,
        now: i64,
    ) -> Result<(), LifecycleRefused> {
        let pipeline = self
            .pipelines
            .get_mut(pipeline_id)
            .map(Arc::make_mut)
            .ok_or(LifecycleRefused::NotFound)?;
        let row = &mut pipeline.row;
        if row.owner == to {
            return Ok(());
        }
        let current = pipeline
            .deployments
            .get(&row.current_version)
            .ok_or(LifecycleRefused::NotFound)?;
        let mut next = super::PipelineDeployment::clone(current);
        next.parent_version = Some(next.version);
        next.version += 1;
        next.owner = to.clone();
        next.deployed_by = by.clone();
        next.deployed_at = now.saturating_mul(1_000);
        // A full refresh that was asked for stays with the version that asked for it.
        for member in &mut next.members {
            member.decision = None;
        }
        row.current_version = next.version;
        row.owner = to.clone();
        row.awaiting_owner = Some(to);
        row.state = PipelineState::Stopped;
        pipeline.deployments.insert(next.version, Arc::new(next));
        halt_runs(&mut pipeline.runs, &mut self.stopping, now);
        Ok(())
    }

    /// One run's record.
    pub(crate) fn run(&self, pipeline_id: &str, run_id: &str) -> Option<&RunRecord> {
        self.runs_of(pipeline_id)
            .iter()
            .find(|run| run.run_id == run_id)
    }

    /// The run that `writer`'s request started before. The same request with another token is refused, and so is one
    /// whose run, or whose deploy without a run, the history no longer has.
    pub(crate) fn run_of_request(
        &self,
        pipeline_id: &str,
        writer: &RunWriter,
    ) -> Result<Option<&RunRecord>, LifecycleRefused> {
        let found = self.runs_of(pipeline_id).iter().find_map(|run| {
            let by = run.writer.as_ref()?;
            (by.request_id == writer.request_id).then_some((run, by.token))
        });
        match found {
            Some((_, token)) if token != writer.token => {
                Err(LifecycleRefused::RequestInUse(writer.request_id.clone()))
            }
            Some((run, _)) => Ok(Some(run)),
            None => {
                let used = self.pipeline(pipeline_id).is_some_and(|pipeline| {
                    pipeline.dropped_requests.contains(&writer.request_id)
                        || pipeline.forgotten_but_named.contains(&writer.request_id)
                });
                if used {
                    return Err(LifecycleRefused::RequestExpired(writer.request_id.clone()));
                }
                // A deploy that got no run holds the request id for its token too.
                self.version_of_request(pipeline_id, writer)?;
                Ok(None)
            }
        }
    }

    /// [`run_of_request`](Self::run_of_request) for a start first sent at `first`: also refused when it has no run and
    /// its request id may be forgotten since. To be asked in the write that deploys or queues the start.
    pub(crate) fn run_of_start(
        &self,
        pipeline_id: &str,
        writer: &RunWriter,
        first: Option<&FirstSent>,
    ) -> Result<Option<&RunRecord>, LifecycleRefused> {
        let (dropped, forgotten) = self.requests_dropped(pipeline_id);
        let run = self.run_of_request(pipeline_id, writer);
        // Noted also when the first send finds a run: a later send counts from here too. An id that was dropped before is
        // one of the `dropped`, so it may be among the forgotten from the first of these on.
        let used = matches!(run, Err(LifecycleRefused::RequestExpired(_)));
        let from = if used { 0 } else { dropped };
        let late = first.is_some_and(|first| forgotten > first.at(from));
        let run = run?;
        if run.is_none() && late {
            return Err(LifecycleRefused::RequestExpired(writer.request_id.clone()));
        }
        Ok(run)
    }

    /// The version that `writer`'s request deployed or found unchanged, the newest: a transfer copies a version with its
    /// names. The same request with another token is refused.
    pub(crate) fn version_of_request(
        &self,
        pipeline_id: &str,
        writer: &RunWriter,
    ) -> Result<Option<u64>, LifecycleRefused> {
        let Some(pipeline) = self.pipeline(pipeline_id) else {
            return Ok(None);
        };
        let made = pipeline.deployments.iter().rev();
        let made = made.map(|(version, d)| (&d.writer, *version));
        let unchanged = pipeline
            .unchanged_deploys
            .iter()
            .rev()
            .map(|(names, version)| (&names.writer, *version));
        let found = made.chain(unchanged).find_map(|(by, version)| {
            let by = by.as_ref()?;
            (by.request_id == writer.request_id).then_some((by.token, version))
        });
        match found {
            Some((token, _)) if token != writer.token => {
                Err(LifecycleRefused::RequestInUse(writer.request_id.clone()))
            }
            found => Ok(found.map(|(_, version)| version)),
        }
    }

    /// The versions open runs still read: a deploy keeps them.
    pub(super) fn versions_in_use(&self, pipeline_id: &str) -> BTreeSet<u64> {
        self.runs_of(pipeline_id)
            .iter()
            .filter(|run| run.is_open())
            .map(|run| run.version)
            .collect()
    }

    /// The version each member was last refreshed at; a member that never was is absent.
    pub(crate) fn refreshed_versions(&self, pipeline_id: &str) -> BTreeMap<DatasetName, u64> {
        self.pipeline(pipeline_id)
            .map(|pipeline| pipeline.refreshed.clone())
            .unwrap_or_default()
    }

    /// The definition a member was last refreshed with.
    pub(crate) fn refreshed_def(&self, pipeline_id: &str, member: &DatasetName) -> Option<DefFp> {
        self.pipeline(pipeline_id)?
            .refreshed_defs
            .get(member)
            .copied()
    }

    /// The last epoch the pipeline committed, also when the history no longer holds its run.
    pub(crate) fn last_epoch(&self, pipeline_id: &str) -> Option<u64> {
        self.pipeline(pipeline_id)?.epoch
    }

    /// The members refreshed since the last epoch.
    pub(crate) fn out_of_step(&self, pipeline_id: &str) -> BTreeSet<DatasetName> {
        self.pipeline(pipeline_id)
            .map(|pipeline| pipeline.out_of_step.clone())
            .unwrap_or_default()
    }

    /// Notes that a member's refresh at `version` committed; the member is out of step until the next epoch.
    pub(crate) fn mark_refreshed(
        &mut self,
        pipeline_id: &str,
        member: &DatasetName,
        version: u64,
        def: DefFp,
    ) {
        let Some(pipeline) = self.pipeline_mut(pipeline_id) else {
            return;
        };
        if pipeline.removed_since(member, version) {
            return;
        }
        pipeline.refreshed_defs.insert(member.clone(), def);
        pipeline.refreshed.insert(member.clone(), version);
        pipeline.out_of_step.insert(member.clone());
    }

    fn run_mut(&mut self, pipeline_id: &str, run_id: &str) -> Option<&mut RunRecord> {
        self.pipeline_mut(pipeline_id)?
            .runs
            .iter_mut()
            .find(|run| run.run_id == run_id)
    }

    fn member_names(&self, pipeline_id: &str, version: u64) -> BTreeSet<DatasetName> {
        self.deployment(pipeline_id, version)
            .map(|found| {
                found
                    .members
                    .iter()
                    .map(|member| member.ident.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Ends the runs of a pipeline that stops: a queued one has nothing to finish, a running one
/// ends itself at its next member.
fn halt_runs(runs: &mut [RunRecord], stopping: &mut BTreeSet<String>, now: i64) {
    for run in runs {
        match run.status {
            RunStatus::Queued => {
                run.status = RunStatus::Cancelled;
                run.ended_at = Some(now);
                run.ended_by = Some(EndedBy::Run);
            }
            RunStatus::Running => {
                stopping.insert(run.run_id.clone());
            }
            _ => {}
        }
    }
}

/// One selection that does the work of both. A selection that names nothing means every member, so it is spelled out
/// when the other one names some.
fn joined(one: &Selections, other: &Selections, members: &BTreeSet<DatasetName>) -> Selections {
    let whole = |of: &Selections| of.refresh.is_empty() && of.full_refresh.is_empty();
    if one.full_refresh_all || other.full_refresh_all {
        return Selections {
            full_refresh_all: true,
            ..Selections::default()
        };
    }
    if whole(one) && whole(other) {
        return Selections::default();
    }
    let mut refresh: BTreeSet<_> = one.refresh.union(&other.refresh).cloned().collect();
    if whole(one) || whole(other) {
        refresh.extend(members.iter().cloned());
    }
    let full_refresh: BTreeSet<_> = one
        .full_refresh
        .union(&other.full_refresh)
        .cloned()
        .collect();
    refresh.retain(|name| !full_refresh.contains(name));
    Selections {
        refresh,
        full_refresh,
        full_refresh_all: false,
    }
}

#[cfg(test)]
#[path = "runs_tests.rs"]
pub(crate) mod tests;
