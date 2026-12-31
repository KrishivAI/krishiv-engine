// SPDX-License-Identifier: Apache-2.0
//! [`ClusterState`]: what the records of the log add up to.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use krishiv_common::{Principal, PrincipalKey};

use super::{
    CacheId, CatalogChange, CatalogKind, ClusterOrigin, End, FillId, GroupUse, Intent, MapOutput,
    MemberId, NewQuery, Notice, Opaque, PayloadRef, QueryId, Record, ReleasedResults, Rerun,
    Secret, StageId, Submit, Term, TermEnd, UnixMillis, Usage, Wish, Worker, WriteOutcome,
};

/// How many terms the state remembers.
const TERMS_KEPT: usize = 20;

/// The rule that a record breaks. Before the record is saved this is an
/// ordinary answer; in the log itself it is a bug.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    /// No record has this query.
    #[error("the query {0:?} is not known")]
    UnknownQuery(QueryId),
    /// The id is taken.
    #[error("the query {0:?} is known already")]
    KnownQuery(QueryId),
    /// The principal has used the operation of this session before.
    #[error("the operation belongs to the query {0:?}")]
    OperationTaken(QueryId),
    /// The query was planned for a cluster that has changed.
    #[error(
        "the query has to be planned again: the protocol is {protocol}, the catalog revision {catalog_revision}"
    )]
    PlanAgain {
        /// The active protocol version.
        protocol: u32,
        /// The catalog revision.
        catalog_revision: u64,
    },
    /// The query's token no longer counts.
    #[error("the token was revoked")]
    TokenRevoked,
    /// The query has ended.
    #[error("the query {0:?} has ended")]
    Ended(QueryId),
    /// The query has ended or its commit has begun, so only its outcome is
    /// open.
    #[error("the commit of the query {0:?} has started")]
    CommitStarted(QueryId),
    /// It was decided already, or on an older state.
    #[error("the record is out of date: {0}")]
    Stale(&'static str),
    /// It can never be right.
    #[error("the record is not valid: {0}")]
    Invalid(&'static str),
}

/// What the leader has to do because of a record. Followers ignore it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    /// The query's token was revoked: cancel it.
    Cancel(QueryId),
}

/// How far a query is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// It waits for a slot.
    Queued,
    /// It runs.
    Running,
    /// Its commit has begun.
    Committing,
    /// It ended.
    Ended,
}

/// One term, for the console.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TermInfo {
    /// The term.
    pub term: Term,
    /// Its leader.
    pub member: MemberId,
    /// The version of the leader's binary.
    pub binary_version: String,
    /// How the term before it ended, if the record says it.
    pub previous: Option<TermEnd>,
}

/// A stage of a running query.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Stage {
    /// The newest stage attempt.
    pub attempt: u32,
    /// The stage attempt of the maps that have run again. All others have 0.
    pub map_attempts: BTreeMap<u32, u32>,
    /// The stage attempt of the last rerun that could change the rows, or 0.
    /// While it stays, all maps together have the same content.
    pub content: u32,
    /// How often maps of this stage were run again.
    pub reruns: u32,
    /// The last of these reruns.
    pub last_rerun: Option<Arc<Rerun>>,
    /// The output that counts, per map partition.
    pub winners: BTreeMap<u32, MapOutput>,
    /// Another plan than the submitted one.
    pub fragment: Option<PayloadRef>,
    /// What each task reads, if the plan was changed.
    pub assignment: Option<Opaque>,
    /// The bounds of a range exchange.
    pub range_bounds: Option<PayloadRef>,
    /// Whether the exchange no longer may be pipelined.
    pub blocking: bool,
    /// The attempts whose usage is counted, as (stage attempt, partition,
    /// attempt), until the stage is finished.
    pub(super) counted: BTreeSet<(u32, u32, u32)>,
    /// The usage of all ended attempts.
    pub usage: Usage,
    /// The newest stage attempt when the stage was last finished.
    pub(super) finished: Option<u32>,
}

impl Stage {
    /// The stage attempt of one map.
    #[must_use]
    pub fn map_attempt(&self, map: u32) -> u32 {
        self.map_attempts.get(&map).copied().unwrap_or(0)
    }
}

/// A query of the log.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub(super) first: NewQuery,
    pub(super) phase: Phase,
    pub(super) stored_plan: Option<PayloadRef>,
    pub(super) takeover: u32,
    pub(super) plan_revision: u32,
    pub(super) rerun: u32,
    pub(super) stages: BTreeMap<StageId, Stage>,
    pub(super) cache_moves: BTreeMap<CacheId, FillId>,
    pub(super) fill_tokens: BTreeMap<(CacheId, FillId), Secret<16>>,
    pub(super) released: Option<ReleasedResults>,
    pub(super) intent: Option<Intent>,
    pub(super) intents: u32,
    pub(super) outcome: Option<WriteOutcome>,
    pub(super) end: Option<(End, UnixMillis)>,
    pub(super) usage: Usage,
    pub(super) usage_incomplete: bool,
    pub(super) lookup_due: bool,
}

impl Query {
    /// The submit, `None` if only a cancel is known.
    #[must_use]
    pub fn submit(&self) -> Option<&Arc<Submit>> {
        match &self.first {
            NewQuery::Submitted(submit) => Some(submit),
            NewQuery::CancelledBefore { .. } => None,
        }
    }

    /// Whose query it is.
    #[must_use]
    pub fn principal(&self) -> &Principal {
        self.first.principal()
    }

    /// How far it is.
    #[must_use]
    pub fn phase(&self) -> Phase {
        self.phase
    }

    /// Where the plan is, `None` if it is not stored.
    #[must_use]
    pub fn plan(&self) -> Option<&PayloadRef> {
        self.stored_plan.as_ref()
    }

    /// How many leaders have taken it over.
    #[must_use]
    pub fn takeover(&self) -> u32 {
        self.takeover
    }

    /// The revision of the plan, 0 as submitted.
    #[must_use]
    pub fn plan_revision(&self) -> u32 {
        self.plan_revision
    }

    /// The number of the last rerun.
    #[must_use]
    pub fn rerun(&self) -> u32 {
        self.rerun
    }

    /// Its stages, as far as a record named them. Empty once it ended.
    #[must_use]
    pub fn stages(&self) -> &BTreeMap<StageId, Stage> {
        &self.stages
    }

    /// The fills that it reads in place of those in its plan.
    #[must_use]
    pub fn cache_moves(&self) -> &BTreeMap<CacheId, FillId> {
        &self.cache_moves
    }

    /// The token of a fill that it runs.
    #[must_use]
    pub fn fill_token(&self, cache: CacheId, fill: FillId) -> Option<&Secret<16>> {
        self.fill_tokens.get(&(cache, fill))
    }

    /// The parts of the result that a client may have begun to read.
    #[must_use]
    pub fn released(&self) -> Option<&ReleasedResults> {
        self.released.as_ref()
    }

    /// The commit that was sent last.
    #[must_use]
    pub fn intent(&self) -> Option<&Intent> {
        self.intent.as_ref()
    }

    /// How many commits were built.
    #[must_use]
    pub fn intents(&self) -> u32 {
        self.intents
    }

    /// What became of the commit.
    #[must_use]
    pub fn outcome(&self) -> Option<&WriteOutcome> {
        self.outcome.as_ref()
    }

    /// How and when it ended.
    #[must_use]
    pub fn end(&self) -> Option<&(End, UnixMillis)> {
        self.end.as_ref()
    }

    /// What it used so far, and whether something is missing in it. The
    /// figures are a lower bound then.
    #[must_use]
    pub fn usage(&self) -> (Usage, bool) {
        let mut sum = self.usage;
        for stage in self.stages.values() {
            sum.add(&stage.usage);
        }
        (sum, self.usage_incomplete)
    }

    /// Whether the outcome of its write has to be looked up after a restore.
    #[must_use]
    pub fn lookup_due(&self) -> bool {
        self.lookup_due
    }
}

/// An operation of a client: principal, session and operation.
type OperationKey = (String, String, String);

fn operation_key(submit: &Submit) -> OperationKey {
    (
        owner(&submit.principal),
        submit.session.clone(),
        submit.operation.clone(),
    )
}

/// Who owns a query: the same user with other groups is still the owner.
fn owner(principal: &Principal) -> String {
    PrincipalKey::of(principal).to_string()
}

/// A key and its number.
type NumberedKey = (u64, Secret<32>);

/// A notice: its text, when it was raised, and who has seen it and when.
type NoticeState = (String, UnixMillis, Option<(String, UnixMillis)>);

/// The state of a cluster. It has no other way to change than
/// [`Self::apply`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ClusterState {
    protocol: u32,
    origin: Option<ClusterOrigin>,
    terms: VecDeque<TermInfo>,
    workers: BTreeMap<String, Worker>,
    queries: BTreeMap<QueryId, Query>,
    operations: BTreeMap<OperationKey, QueryId>,
    last_admission_seq: u64,
    catalog_revision: u64,
    catalog: BTreeMap<(CatalogKind, String), Opaque>,
    functions_imported: bool,
    resources: Option<Opaque>,
    quota_use: Option<(UnixMillis, Vec<GroupUse>)>,
    notices: BTreeMap<u64, NoticeState>,
    revoked: BTreeMap<String, UnixMillis>,
    mac_key: Option<NumberedKey>,
    previous_mac_key: Option<NumberedKey>,
}

impl ClusterState {
    /// Checks `record` and changes nothing.
    ///
    /// # Errors
    /// The first rule that it breaks.
    pub fn check(&self, record: &Record) -> Result<(), Refusal> {
        if self.origin.is_none()
            && !matches!(
                record,
                Record::ClusterVersion { .. } | Record::TermStart { .. } | Record::ClusterOrigin(_)
            )
        {
            return Err(Refusal::Invalid("the cluster has no origin yet"));
        }
        match record {
            Record::ClusterVersion { protocol: 0 } => {
                Err(Refusal::Invalid("the protocol version is 0"))
            }
            Record::ClusterVersion { protocol } => {
                newer(*protocol >= self.protocol, "the protocol version goes back")
            }
            Record::Worker(worker) => self.check_worker(worker),
            Record::TermStart { term, .. } => newer(
                self.terms.back().is_none_or(|last| *term > last.term),
                "a newer term has started",
            ),
            Record::ClusterOrigin(origin) => self.check_origin(origin),
            Record::Query { id, query } => self.check_new_query(*id, query),
            Record::QueryChange { id, change } => self.query_or(*id)?.check(*id, change),
            Record::QueryRemoved { id, dismissed } => {
                let query = self.query_or(*id)?;
                valid(query.phase == Phase::Ended, "the query has not ended")?;
                valid(
                    *dismissed || !query.lookup_due,
                    "the outcome of the write is not known yet",
                )
            }
            Record::Catalog { revision, change } => {
                self.check_revision(*revision)?;
                match change {
                    CatalogChange::Remove { kind, name } => newer(
                        self.catalog.contains_key(&(*kind, name.clone())),
                        "the definition is gone",
                    ),
                    CatalogChange::FunctionsImported => {
                        newer(!self.functions_imported, "the functions are imported")
                    }
                    CatalogChange::Put { .. } => Ok(()),
                }
            }
            Record::Resources { revision, .. } => self.check_revision(*revision),
            Record::QuotaUse { period_start, .. } => newer(
                self.quota_use
                    .as_ref()
                    .is_none_or(|(start, _)| period_start >= start),
                "a newer period has begun",
            ),
            Record::Notice(Notice::Raised { number, .. }) => next(*number, self.last_notice()),
            Record::Notice(Notice::Acknowledged { number, .. }) => match self.notices.get(number) {
                None => Err(Refusal::Invalid("the notice is not known")),
                Some((_, _, seen)) => newer(seen.is_none(), "the notice is acknowledged"),
            },
            Record::TokenRevoked {
                revision, token, ..
            } => {
                newer(
                    !self.revoked.contains_key(token),
                    "the token is revoked already",
                )?;
                self.check_revision(*revision)
            }
            Record::MacKey { number, .. } => {
                next(*number, self.mac_key.map_or(0, |(number, _)| number))
            }
        }
    }

    /// Checks `record` with [`Self::check`] and carries it out. Returns what
    /// a leader has to do because of it.
    ///
    /// # Errors
    /// The first rule that it breaks. The state has not changed then. For a
    /// record of the log this is a bug, and the coordinator has to stop:
    /// going on would hide it.
    pub fn apply(&mut self, record: &Record) -> Result<Vec<Effect>, Refusal> {
        self.check(record)?;
        match record {
            Record::ClusterVersion { protocol } => self.protocol = *protocol,
            Record::Worker(worker) => {
                self.workers.insert(worker.node.clone(), worker.clone());
            }
            Record::TermStart {
                term,
                member,
                binary_version,
                previous,
            } => {
                if self.terms.len() == TERMS_KEPT {
                    self.terms.pop_front();
                }
                self.terms.push_back(TermInfo {
                    term: *term,
                    member: *member,
                    binary_version: binary_version.clone(),
                    previous: *previous,
                });
            }
            Record::ClusterOrigin(origin) => {
                if let ClusterOrigin::Restored { at, .. } = origin {
                    for query in self.queries.values_mut() {
                        query.restored(*at);
                    }
                }
                self.origin = Some(origin.clone());
            }
            Record::Query { id, query } => self.add_query(*id, query),
            Record::QueryChange { id, change } => {
                if let Some(query) = self.queries.get_mut(id) {
                    query.change(change);
                }
            }
            Record::QueryRemoved { id, .. } => self.remove_query(*id),
            Record::Catalog { revision, change } => {
                self.catalog_revision = *revision;
                match change {
                    CatalogChange::Put {
                        kind,
                        name,
                        definition,
                    } => {
                        self.catalog
                            .insert((*kind, name.clone()), definition.clone());
                    }
                    CatalogChange::Remove { kind, name } => {
                        self.catalog.remove(&(*kind, name.clone()));
                    }
                    CatalogChange::FunctionsImported => self.functions_imported = true,
                }
            }
            Record::Resources { revision, config } => {
                self.catalog_revision = *revision;
                self.resources = Some(config.clone());
            }
            Record::QuotaUse {
                period_start,
                groups,
            } => self.quota_use = Some((*period_start, groups.clone())),
            Record::Notice(Notice::Raised { number, text, at }) => {
                self.notices.insert(*number, (text.clone(), *at, None));
            }
            Record::Notice(Notice::Acknowledged { number, by, at }) => {
                if let Some((_, _, seen)) = self.notices.get_mut(number) {
                    *seen = Some((by.clone(), *at));
                }
            }
            Record::TokenRevoked {
                revision,
                token,
                expires,
                at,
            } => {
                self.catalog_revision = *revision;
                self.revoked.retain(|_, end| *end > *at);
                self.revoked.insert(token.clone(), *expires);
                return Ok(self.queries_of_token(token));
            }
            Record::MacKey { number, key, .. } => {
                self.previous_mac_key = self.mac_key.replace((*number, *key));
            }
        }
        Ok(Vec::new())
    }

    fn check_worker(&self, worker: &Worker) -> Result<(), Refusal> {
        valid(!worker.node.is_empty(), "the node has no id")?;
        let Some(known) = self.workers.get(&worker.node) else {
            return valid(
                worker.wish_revision == 0 && worker.wish == Wish::Active && !worker.removed,
                "a new node is active and has no wish",
            );
        };
        newer(!known.removed, "the node was removed")?;
        valid(
            worker.certificate == known.certificate && worker.role == known.role,
            "the node has another certificate or role",
        )?;
        if worker.wish_revision == known.wish_revision {
            return valid(
                worker.wish == known.wish && worker.call == known.call,
                "the wish changed without a new revision",
            );
        }
        next(worker.wish_revision, known.wish_revision)?;
        if let (Some(new), Some(old)) = (&worker.call, &known.call) {
            newer(new.request != old.request, "the request was answered")?;
        }
        valid(
            !matches!(known.wish, Wish::Leave { .. }) || matches!(worker.wish, Wish::Leave { .. }),
            "a node that leaves cannot be called back",
        )
    }

    fn check_origin(&self, origin: &ClusterOrigin) -> Result<(), Refusal> {
        match (origin, &self.origin) {
            (ClusterOrigin::CreatedNew { incarnation, .. }, None) => {
                valid(*incarnation == 1, "a new cluster has the incarnation 1")
            }
            (ClusterOrigin::CreatedNew { .. }, Some(_)) => {
                Err(Refusal::Stale("the cluster has an origin"))
            }
            (ClusterOrigin::Restored { .. }, None) => {
                Err(Refusal::Invalid("there is no state that was restored"))
            }
            // A copy can be restored as another cluster, so the id may differ.
            (ClusterOrigin::Restored { incarnation, .. }, Some(old)) => newer(
                *incarnation > incarnation_of(old),
                "the incarnation is not a newer one",
            ),
        }
    }

    fn check_new_query(&self, id: QueryId, query: &NewQuery) -> Result<(), Refusal> {
        valid(!query.principal().is_unset(), "the query has no principal")?;
        let known = self.queries.get(&id);
        let NewQuery::Submitted(submit) = query else {
            return known.map_or(Ok(()), |_| Err(Refusal::KnownQuery(id)));
        };
        // A cancel refuses only its own principal's submit. Otherwise anybody
        // could block the query of a stranger.
        if let Some(known) = known
            && (known.submit().is_some() || owner(known.principal()) == owner(&submit.principal))
        {
            return Err(Refusal::KnownQuery(id));
        }
        if submit.protocol != self.protocol || submit.catalog_revision != self.catalog_revision {
            return Err(Refusal::PlanAgain {
                protocol: self.protocol,
                catalog_revision: self.catalog_revision,
            });
        }
        if let Some(token) = &submit.agent_token
            && self.revoked.contains_key(token)
        {
            return Err(Refusal::TokenRevoked);
        }
        if let Some(other) = self.operations.get(&operation_key(submit)) {
            return Err(Refusal::OperationTaken(*other));
        }
        newer(
            submit.admission_seq > self.last_admission_seq,
            "the place in the order of admission is taken",
        )?;
        valid(
            submit.write.is_none() || matches!(submit.plan, super::PlanPlace::Stored(_)),
            "the plan of a write has to be stored",
        )
    }

    fn check_revision(&self, revision: u64) -> Result<(), Refusal> {
        next(revision, self.catalog_revision)
    }

    fn add_query(&mut self, id: QueryId, query: &NewQuery) {
        if let NewQuery::Submitted(submit) = query {
            self.operations.insert(operation_key(submit), id);
            self.last_admission_seq = submit.admission_seq;
        }
        self.queries.insert(id, Query::new(query.clone()));
    }

    fn remove_query(&mut self, id: QueryId) {
        if let Some(query) = self.queries.remove(&id)
            && let Some(submit) = query.submit()
        {
            self.operations.remove(&operation_key(submit));
        }
    }

    fn query_or(&self, id: QueryId) -> Result<&Query, Refusal> {
        self.queries.get(&id).ok_or(Refusal::UnknownQuery(id))
    }

    /// The queries of `token` that can still be cancelled.
    fn queries_of_token(&self, token: &str) -> Vec<Effect> {
        self.queries
            .iter()
            .filter(|(_, q)| matches!(q.phase, Phase::Queued | Phase::Running))
            .filter(|(_, q)| {
                q.submit()
                    .is_some_and(|s| s.agent_token.as_deref() == Some(token))
            })
            .map(|(id, _)| Effect::Cancel(*id))
            .collect()
    }

    /// The active protocol version, 0 before the first record of it.
    #[must_use]
    pub fn protocol(&self) -> u32 {
        self.protocol
    }

    /// Where the cluster comes from.
    #[must_use]
    pub fn origin(&self) -> Option<&ClusterOrigin> {
        self.origin.as_ref()
    }

    /// The last terms, the newest at the end.
    #[must_use]
    pub fn terms(&self) -> &VecDeque<TermInfo> {
        &self.terms
    }

    /// Every node by its id, also the removed ones.
    #[must_use]
    pub fn workers(&self) -> &BTreeMap<String, Worker> {
        &self.workers
    }

    /// A query.
    #[must_use]
    pub fn query(&self, id: QueryId) -> Option<&Query> {
        self.queries.get(&id)
    }

    /// Every query.
    #[must_use]
    pub fn queries(&self) -> &BTreeMap<QueryId, Query> {
        &self.queries
    }

    /// The last place in the order of admission that was given out.
    #[must_use]
    pub fn last_admission_seq(&self) -> u64 {
        self.last_admission_seq
    }

    /// The revision of the catalog, the resource groups and the revoked
    /// tokens.
    #[must_use]
    pub fn catalog_revision(&self) -> u64 {
        self.catalog_revision
    }

    /// The definitions of the catalog.
    #[must_use]
    pub fn catalog(&self) -> &BTreeMap<(CatalogKind, String), Opaque> {
        &self.catalog
    }

    /// Whether the functions of an earlier release have been taken over.
    #[must_use]
    pub fn functions_imported(&self) -> bool {
        self.functions_imported
    }

    /// The configuration of the resource groups.
    #[must_use]
    pub fn resources(&self) -> Option<&Opaque> {
        self.resources.as_ref()
    }

    /// When the running quota period began, and the use in it.
    #[must_use]
    pub fn quota_use(&self) -> Option<&(UnixMillis, Vec<GroupUse>)> {
        self.quota_use.as_ref()
    }

    /// The numbers and texts of the notices that nobody has acknowledged.
    pub fn open_notices(&self) -> impl Iterator<Item = (u64, &str)> {
        self.notices
            .iter()
            .filter(|(_, (_, _, seen))| seen.is_none())
            .map(|(number, (text, _, _))| (*number, text.as_str()))
    }

    /// The number of the last notice, 0 before the first.
    #[must_use]
    pub fn last_notice(&self) -> u64 {
        self.notices
            .last_key_value()
            .map_or(0, |(number, _)| *number)
    }

    /// Whether a token was revoked.
    #[must_use]
    pub fn is_revoked(&self, token: &str) -> bool {
        self.revoked.contains_key(token)
    }

    /// The key for new page tokens and confirmations, and the one before it.
    #[must_use]
    pub fn mac_keys(&self) -> (Option<&Secret<32>>, Option<&Secret<32>>) {
        (
            self.mac_key.as_ref().map(|(_, key)| key),
            self.previous_mac_key.as_ref().map(|(_, key)| key),
        )
    }
}

fn incarnation_of(origin: &ClusterOrigin) -> u64 {
    match origin {
        ClusterOrigin::CreatedNew { incarnation, .. }
        | ClusterOrigin::Restored { incarnation, .. } => *incarnation,
    }
}

/// `Invalid` unless `ok`.
pub(super) fn valid(ok: bool, rule: &'static str) -> Result<(), Refusal> {
    if ok {
        Ok(())
    } else {
        Err(Refusal::Invalid(rule))
    }
}

/// `Stale` unless `ok`.
pub(super) fn newer(ok: bool, rule: &'static str) -> Result<(), Refusal> {
    if ok {
        Ok(())
    } else {
        Err(Refusal::Stale(rule))
    }
}

/// Whether `number` comes right after `last`.
pub(super) fn next(number: impl Into<u64>, last: impl Into<u64>) -> Result<(), Refusal> {
    let (number, last) = (number.into(), last.into());
    newer(number > last, "the number was used before")?;
    valid(number - last == 1, "a number was left out")
}
