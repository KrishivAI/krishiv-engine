// SPDX-License-Identifier: Apache-2.0
//! The rules of one query: which change its state allows, and what the change
//! does. [`Query::check`] and [`Query::change`] have one arm per change.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::state::{Phase, Query, Refusal, Stage, newer, next, valid};
use super::{
    End, FillToken, Intent, IntentTarget, MapOutput, NewQuery, Outputs, PlanPlace, QueryChange,
    QueryId, ReleasedResults, Rerun, UnixMillis, Usage, WriteOutcome,
};

impl Query {
    /// The query after its first record.
    pub(super) fn new(first: NewQuery) -> Self {
        let (phase, stored_plan, end) = match &first {
            NewQuery::Submitted(submit) => (
                if submit.admitted {
                    Phase::Running
                } else {
                    Phase::Queued
                },
                match &submit.plan {
                    PlanPlace::Stored(plan) => Some(plan.clone()),
                    PlanPlace::NotStored => None,
                },
                None,
            ),
            NewQuery::CancelledBefore { at, .. } => {
                (Phase::Ended, None, Some((End::Cancelled, *at)))
            }
        };
        Self {
            first,
            phase,
            stored_plan,
            takeover: 0,
            plan_revision: 0,
            rerun: 0,
            stages: BTreeMap::new(),
            cache_moves: BTreeMap::new(),
            fill_tokens: BTreeMap::new(),
            released: None,
            intent: None,
            intents: 0,
            outcome: None,
            end,
            usage: Usage::default(),
            usage_incomplete: false,
            lookup_due: false,
        }
    }

    /// Whether the state allows `change`.
    pub(super) fn check(&self, id: QueryId, change: &QueryChange) -> Result<(), Refusal> {
        match (change, self.phase) {
            // The one change after the end: an unknown outcome was found.
            (QueryChange::Outcome(_), Phase::Ended) => {
                let open = self.outcome.is_none()
                    && (self.lookup_due || matches!(self.end, Some((End::OutcomeUnknown(_), _))));
                return if open {
                    Ok(())
                } else {
                    Err(Refusal::Ended(id))
                };
            }
            (_, Phase::Ended) => return Err(Refusal::Ended(id)),
            (
                QueryChange::Intent(_) | QueryChange::Outcome(_) | QueryChange::Ended { .. },
                Phase::Committing,
            )
            | (
                QueryChange::Admitted
                | QueryChange::PlanStored(_)
                | QueryChange::TakenOver { .. }
                | QueryChange::Ended { .. },
                Phase::Queued,
            )
            | (_, Phase::Running) => {}
            (_, Phase::Committing) => return Err(Refusal::CommitStarted(id)),
            (_, Phase::Queued) => return Err(Refusal::Invalid("the query was not admitted")),
        }
        match change {
            QueryChange::Admitted => {
                newer(self.phase == Phase::Queued, "the query is admitted already")
            }
            QueryChange::PlanStored(_) => {
                newer(self.stored_plan.is_none(), "the plan is stored already")
            }
            QueryChange::TakenOver { takeover } => next(*takeover, self.takeover),
            QueryChange::PlanRevised(plan) => next(plan.revision, self.plan_revision),
            QueryChange::Outputs(outputs) => self.check_outputs(outputs),
            QueryChange::Rerun(rerun) => self.check_rerun(rerun),
            QueryChange::CacheMoves(_) => Ok(()),
            QueryChange::FillTokens(tokens) => self.check_fills(tokens),
            QueryChange::Released(results) => self.check_released(results),
            QueryChange::Intent(intent) => self.check_intent(id, intent),
            QueryChange::Outcome(_) => {
                valid(self.phase == Phase::Committing, "nothing was committed")?;
                newer(self.outcome.is_none(), "the outcome is known already")
            }
            QueryChange::Ended { end, .. } => self.check_end(id, end),
        }
    }

    fn check_outputs(&self, outputs: &Outputs) -> Result<(), Refusal> {
        let none = Stage::default();
        let mut won = BTreeSet::new();
        for winner in &outputs.winners {
            let stage = self.stages.get(&winner.stage).unwrap_or(&none);
            newer(
                winner.stage_attempt == stage.map_attempt(winner.map),
                "the map runs in another stage attempt",
            )?;
            newer(
                !stage.winners.contains_key(&winner.map) && won.insert((winner.stage, winner.map)),
                "the map has a winner",
            )?;
            valid(
                winner.rerun <= self.rerun,
                "the attempt started after a rerun that is not known",
            )?;
            valid(
                winner.holder.is_some() || winner.object.is_some(),
                "the output is nowhere",
            )?;
            valid(
                winner
                    .observed
                    .as_ref()
                    .is_none_or(|o| o.0.len() <= MapOutput::MAX_OBSERVED),
                "the observed metrics are too large",
            )?;
        }
        for copy in &outputs.published {
            let known = self
                .stages
                .get(&copy.stage)
                .and_then(|s| s.winners.get(&copy.map))
                .or_else(|| {
                    let mut new = outputs.winners.iter();
                    new.find(|w| (w.stage, w.map) == (copy.stage, copy.map))
                });
            newer(
                known.is_some_and(|w| {
                    (w.stage_attempt, w.attempt) == (copy.stage_attempt, copy.attempt)
                }),
                "the copy is not of the winner",
            )?;
        }
        let mut counted = BTreeSet::new();
        for usage in &outputs.usage {
            let key = (usage.stage_attempt, usage.partition, usage.attempt);
            let stage = self.stages.get(&usage.stage).unwrap_or(&none);
            newer(
                !stage.counted.contains(&key) && counted.insert((usage.stage, key)),
                "the usage of the attempt is counted already",
            )?;
        }
        Ok(())
    }

    fn check_rerun(&self, rerun: &Rerun) -> Result<(), Refusal> {
        next(rerun.number, self.rerun)?;
        let none = Stage::default();
        let mut again = BTreeSet::new();
        let mut stages = BTreeSet::new();
        for part in &rerun.stages {
            valid(stages.insert(part.stage), "a stage is named twice")?;
            valid(!part.maps.is_empty(), "a stage has no map that runs again")?;
            let stage = self.stages.get(&part.stage).unwrap_or(&none);
            next(part.stage_attempt, stage.attempt)?;
            again.extend(part.maps.iter().map(|map| (part.stage, *map)));
        }
        // An output whose only copy is discarded has to be made again.
        for (id, name) in &rerun.discarded_objects {
            let Some(stage) = self.stages.get(id) else {
                continue;
            };
            let lost = stage.winners.values().any(|w| {
                w.holder.is_none()
                    && w.object.as_ref().is_some_and(|o| o.name == *name)
                    && !again.contains(&(*id, w.map))
            });
            valid(!lost, "a discarded output is not made again")?;
        }
        self.check_fills(&rerun.fills)
    }

    fn check_fills(&self, fills: &[FillToken]) -> Result<(), Refusal> {
        let mut named = BTreeSet::new();
        for f in fills {
            newer(
                !self.fill_tokens.contains_key(&(f.cache, f.fill))
                    && named.insert((f.cache, f.fill)),
                "the fill has a token",
            )?;
        }
        Ok(())
    }

    fn check_released(&self, results: &ReleasedResults) -> Result<(), Refusal> {
        // A partition of which no row was sent may get another attempt; the
        // ticket and its owner stay.
        newer(
            self.released
                .as_ref()
                .is_none_or(|r| r.ticket == results.ticket && r.owner == results.owner),
            "the results were released under another ticket",
        )
    }

    fn check_intent(&self, id: QueryId, intent: &Intent) -> Result<(), Refusal> {
        let Some(write) = self.first_write() else {
            return Err(Refusal::Invalid("the query writes nothing"));
        };
        valid(
            write.write_id == intent.write_id,
            "the commit has another write id",
        )?;
        if self.outcome.is_some() {
            return Err(Refusal::CommitStarted(id));
        }
        match (&intent.target, self.intent.as_ref().map(|i| &i.target)) {
            (IntentTarget::Table(new), old) => {
                valid(
                    write.table.as_ref().is_some_and(|t| t.table == new.table),
                    "the commit goes to another table",
                )?;
                let sent = match old {
                    Some(IntentTarget::Table(old)) => {
                        let mut sent = old.sent.clone();
                        sent.push(old.base);
                        sent
                    }
                    _ => Vec::new(),
                };
                valid(new.sent == sent, "the earlier commits are not listed")
            }
            (IntentTarget::Opaque { .. }, None) => valid(
                write.table.is_none(),
                "a commit to a table has to say how it can be found",
            ),
            // The sink cannot be asked, so a second try could commit twice.
            (IntentTarget::Opaque { .. }, Some(_)) => Err(Refusal::CommitStarted(id)),
        }
    }

    fn check_end(&self, id: QueryId, end: &End) -> Result<(), Refusal> {
        valid(
            !matches!(end, End::ClusterRestored | End::OutcomeUnknownAfterRestore),
            "only the restore of the cluster ends a query this way",
        )?;
        if self.phase != Phase::Committing {
            return valid(
                !matches!(end, End::OutcomeUnknown(_)),
                "nothing was sent, so the outcome is known",
            );
        }
        match (end, &self.outcome) {
            (End::Finished, Some(WriteOutcome::Committed { .. }))
            | (End::Failed(_), Some(WriteOutcome::Failed(_)))
            | (End::OutcomeUnknown(_), None) => Ok(()),
            (End::Cancelled, _) => Err(Refusal::CommitStarted(id)),
            _ => Err(Refusal::Invalid("the end does not fit the outcome")),
        }
    }

    /// Carries out a change that [`Self::check`] has allowed.
    pub(super) fn change(&mut self, change: &QueryChange) {
        match change {
            QueryChange::Admitted => self.phase = Phase::Running,
            QueryChange::PlanStored(plan) => self.stored_plan = Some(plan.clone()),
            QueryChange::TakenOver { takeover } => self.takeover = *takeover,
            QueryChange::PlanRevised(plan) => {
                self.plan_revision = plan.revision;
                for (id, fragment) in &plan.fragments {
                    self.stage(*id).fragment = Some(fragment.clone());
                }
                for (id, assignment) in &plan.assignments {
                    self.stage(*id).assignment = Some(assignment.clone());
                }
                for (id, bounds) in &plan.range_bounds {
                    self.stage(*id).range_bounds = Some(bounds.clone());
                }
            }
            QueryChange::Outputs(outputs) => self.take_outputs(outputs),
            QueryChange::Rerun(rerun) => self.run_again(rerun),
            QueryChange::CacheMoves(moves) => self.cache_moves.extend(moves.iter().copied()),
            QueryChange::FillTokens(tokens) => self.take_tokens(tokens),
            QueryChange::Released(results) => self.released = Some(results.clone()),
            QueryChange::Intent(intent) => {
                self.phase = Phase::Committing;
                self.intent = Some(intent.clone());
                self.intents += 1;
            }
            QueryChange::Outcome(outcome) => {
                self.outcome = Some(outcome.clone());
                self.lookup_due = false;
            }
            QueryChange::Ended { end, at } => self.finish(end.clone(), *at),
        }
    }

    fn take_outputs(&mut self, outputs: &Outputs) {
        for winner in &outputs.winners {
            self.stage(winner.stage)
                .winners
                .insert(winner.map, winner.clone());
        }
        for copy in &outputs.published {
            if let Some(winner) = self.stage(copy.stage).winners.get_mut(&copy.map) {
                winner.object = Some(copy.object.clone());
            }
        }
        for report in &outputs.usage {
            let stage = self.stage(report.stage);
            // The attempts of a finished stage are no longer told apart, so a
            // late report could be one that is in the sum already.
            if stage.finished.is_some_and(|f| report.stage_attempt <= f) {
                self.usage_incomplete = true;
                continue;
            }
            stage
                .counted
                .insert((report.stage_attempt, report.partition, report.attempt));
            stage.usage.add(&report.usage);
        }
        for id in &outputs.finished_stages {
            let stage = self.stage(*id);
            stage.finished = Some(stage.attempt);
            stage.counted.clear();
        }
    }

    fn run_again(&mut self, rerun: &Rerun) {
        let record = Arc::new(rerun.clone());
        self.rerun = rerun.number;
        for part in &rerun.stages {
            let stage = self.stage(part.stage);
            stage.attempt = part.stage_attempt;
            stage.reruns += 1;
            stage.last_rerun = Some(Arc::clone(&record));
            if part.other_rows {
                stage.content = part.stage_attempt;
            }
            for map in &part.maps {
                stage.winners.remove(map);
                stage.map_attempts.insert(*map, part.stage_attempt);
            }
        }
        for (id, name) in &rerun.discarded_objects {
            for winner in self.stage(*id).winners.values_mut() {
                if winner.object.as_ref().is_some_and(|o| o.name == *name) {
                    winner.object = None;
                }
            }
        }
        self.take_tokens(&rerun.fills);
        self.cache_moves
            .extend(rerun.fills.iter().map(|f| (f.cache, f.fill)));
        for id in &rerun.now_blocking {
            self.stage(*id).blocking = true;
        }
        for id in &rerun.discarded_bounds {
            self.stage(*id).range_bounds = None;
        }
    }

    fn take_tokens(&mut self, tokens: &[FillToken]) {
        self.fill_tokens
            .extend(tokens.iter().map(|f| ((f.cache, f.fill), f.token)));
    }

    /// Ends the query. What only a running query needs is dropped at once.
    fn finish(&mut self, end: End, at: UnixMillis) {
        // Attempts that still ran are stopped, and what they used is not
        // reported any more.
        let (usage, incomplete) = self.usage();
        self.usage = usage;
        self.usage_incomplete = incomplete || end != End::Finished;
        self.stages.clear();
        self.cache_moves.clear();
        self.fill_tokens.clear();
        self.phase = Phase::Ended;
        self.end = Some((end, at));
    }

    /// The cluster goes on from a copy of its state. Anything may have
    /// happened after the copy: the query may have ended, and its write may
    /// be in the table. So it never runs again, and a write is looked up.
    pub(super) fn restored(&mut self, at: UnixMillis) {
        let writes = self.first_write().is_some();
        if self.phase != Phase::Ended {
            // An outcome in the copy is a fact, whatever came after it.
            self.lookup_due = writes && self.outcome.is_none();
            let end = match &self.outcome {
                Some(WriteOutcome::Committed { .. }) => End::Finished,
                Some(WriteOutcome::Failed(why)) => End::Failed(why.clone()),
                None if writes => End::OutcomeUnknownAfterRestore,
                None => End::ClusterRestored,
            };
            self.finish(end, at);
        } else if matches!(self.end, Some((End::OutcomeUnknown(_), _))) && self.outcome.is_none() {
            self.lookup_due = true;
        }
    }

    fn first_write(&self) -> Option<&super::WriteTarget> {
        self.submit().and_then(|s| s.write.as_ref())
    }

    fn stage(&mut self, id: super::StageId) -> &mut Stage {
        self.stages.entry(id).or_default()
    }
}
