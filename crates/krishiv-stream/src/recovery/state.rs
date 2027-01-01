// SPDX-License-Identifier: Apache-2.0
//! The operator state of a starting query (design 0.4-DS, DS-1): which backend holds it
//! ([`QueryState`]), what it may take from the process ([`StateClaim`]: instances and memory), and
//! opening it, empty or from the restored manifest ([`StateStart::open`]).
//!
//! The backend follows from the checkpoint location and is never replaced silently: with a
//! location the state is durable, or the start is refused; without one it lives in memory and the
//! query cannot be restarted from a checkpoint.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use futures::StreamExt as _;
use krishiv_common::config::{Config, ConfigValue};
use krishiv_common::config::{
    STATE_MAX_INSTANCES_PER_WORKER, STATE_STORE, STREAM_RESTORE_ON_DEFINITION_CHANGE,
};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivStateStoreMismatch, KrishivUnsupportedFeature,
};
use krishiv_kernels::hash::routing::{KEY_GROUPS, key_group_range};
use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation};
use krishiv_state::{
    InstanceBudget, InstanceReservation, MemoryBackend, Restore, StateBackend, StateCache,
    StateCacheClaim, StateHandle, StateNamespace, StateOperatorId, StateSlots, StateSnapshot,
    VerifyDepth,
};
#[cfg(feature = "slatedb")]
use krishiv_state::{SlateDbBackend, SlateDbOptions, StateStore};
use krishiv_store::{ParsedUrl, StoreRegistry};
use krishiv_types::stream::{EpochId, QueryId};

use super::recorded::RecordedStore;
use super::source_check::{SourceFacts, check_sources, source_warning};
use super::{StartChecks, Started, VerifyError};
use crate::coordinator::log_position::LogPosition;
use crate::coordinator::store::CheckpointStore;
use crate::coordinator::sweep::Sweeper;
use crate::manifest::Manifest;
use crate::plan_check::{
    Matching, OnDefinitionChange, OperatorDescriptor, check_manifest_operators, check_plan_names,
    definition_changes,
};
use crate::state_layout::{OperatorLayout, RestoreFrom};

/// The name of the SlateDB store, in the setting and in its snapshots.
pub(crate) const SLATEDB: &str = "slatedb";

/// The store of a new query without `krishiv.state.store`.
const DEFAULT_STORE: &str = SLATEDB;

/// State instances opened at the same time by one start.
const OPEN_AT_ONCE: usize = 16;

/// Where a query's checkpoint is. The state is kept under the same root (design DS §2).
#[derive(Clone)]
pub enum CheckpointLocation {
    /// A directory of this machine that exists.
    Directory(PathBuf),
    /// An object store location.
    Remote {
        /// Builds the store.
        registry: Arc<StoreRegistry>,
        /// The checkpoint root.
        url: Box<ParsedUrl>,
    },
}

impl fmt::Debug for CheckpointLocation {
    /// Without the location's address: it may hold credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Directory(path) => f.debug_tuple("Directory").field(path).finish(),
            Self::Remote { .. } => f.debug_struct("Remote").finish_non_exhaustive(),
        }
    }
}

/// The state backend of one query.
#[derive(Clone)]
pub struct QueryState {
    inner: Inner,
}

#[derive(Clone)]
enum Inner {
    Stateless,
    Memory(Arc<MemoryBackend>),
    #[cfg(feature = "slatedb")]
    Slate(SlateDbBackend),
}

impl fmt::Debug for QueryState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.inner {
            Inner::Stateless => "QueryState::Stateless",
            Inner::Memory(_) => "QueryState::Memory",
            #[cfg(feature = "slatedb")]
            Inner::Slate(_) => "QueryState::SlateDb",
        })
    }
}

impl QueryState {
    /// The backend for a query: none when it is not `stateful`, memory when it has no checkpoint
    /// `location`, durable state under the location otherwise, read through `cache`: the one cache of
    /// the engine runtime, which all its queries share.
    ///
    /// The durable store is the one the location has already (`recorded`, from
    /// [`recorded_store`](super::recorded_store)), so that a new default changes nothing for a
    /// running query; before the first checkpoint `krishiv.state.store` decides. This is the only
    /// place outside krishiv-state that names the stores.
    ///
    /// # Errors
    /// `KRISHIV_STATE_STORE_MISMATCH` when the setting names another store than the location has;
    /// `KRISHIV_UNSUPPORTED_FEATURE` when this build lacks the store or the location cannot be
    /// written to; `CANNOT_LOAD_STATE_STORE` when it cannot be opened. The first two come before
    /// anything is opened.
    pub fn choose(
        location: Option<&CheckpointLocation>,
        stateful: bool,
        config: &Config,
        recorded: Option<&RecordedStore>,
        cache: &Arc<StateCache>,
    ) -> Result<Self, KrishivError> {
        match location {
            _ if !stateful => Ok(Self {
                inner: Inner::Stateless,
            }),
            None => Ok(Self::memory()),
            Some(location) => match store_for(config, recorded)? {
                SLATEDB => Self::slate_at(location, config, cache),
                other => Err(no_store(other, recorded)),
            },
        }
    }

    #[cfg(feature = "slatedb")]
    fn slate_at(
        location: &CheckpointLocation,
        config: &Config,
        cache: &Arc<StateCache>,
    ) -> Result<Self, KrishivError> {
        let options = SlateDbOptions::from_config(config);
        let backend = match location {
            CheckpointLocation::Directory(dir) => SlateDbBackend::local(dir, &options)?,
            CheckpointLocation::Remote { registry, url } => SlateDbBackend::new(
                StateStore::remote(registry, url)?,
                url.key.clone(),
                &options,
            ),
        };
        Ok(Self::slatedb(backend.with_cache(Arc::clone(cache))))
    }

    #[cfg(not(feature = "slatedb"))]
    fn slate_at(
        _: &CheckpointLocation,
        _: &Config,
        _: &Arc<StateCache>,
    ) -> Result<Self, KrishivError> {
        Err(KrishivUnsupportedFeature {
            feature: "durable state in a streaming query with a checkpoint location, in a build \
                      without the `slatedb` feature; use a build that has it, or run the query \
                      without a checkpoint location"
                .to_owned(),
        }
        .into())
    }

    /// State in memory, lost when the query ends.
    #[must_use]
    pub fn memory() -> Self {
        Self {
            inner: Inner::Memory(Arc::new(MemoryBackend::new())),
        }
    }

    /// State in `backend`.
    #[cfg(feature = "slatedb")]
    #[must_use]
    pub fn slatedb(backend: SlateDbBackend) -> Self {
        Self {
            inner: Inner::Slate(backend),
        }
    }

    /// The backend, or `None` for a stateless query.
    #[must_use]
    pub fn backend(&self) -> Option<Arc<dyn StateBackend>> {
        match &self.inner {
            Inner::Stateless => None,
            Inner::Memory(memory) => Some(Arc::clone(memory) as _),
            #[cfg(feature = "slatedb")]
            Inner::Slate(slate) => Some(Arc::new(slate.clone())),
        }
    }

    /// Seals checkpoint `epoch` in the backend ([`StateBackend::seal`]): what a query's
    /// [`CheckpointWriter::seal`](crate::coordinator::io::CheckpointWriter::seal) calls.
    ///
    /// # Errors
    /// The backend's; an internal error when a stateless query has snapshots.
    pub async fn seal(
        &self,
        epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> Result<Vec<StateSnapshot>, KrishivError> {
        match self.backend() {
            Some(backend) => backend.seal(epoch, snapshots).await,
            None if snapshots.is_empty() => Ok(snapshots),
            None => Err(InternalError {
                message: format!("a stateless query has state in checkpoint {}", epoch.0),
            }
            .into()),
        }
    }

    /// The backend names whose snapshots it reads
    /// ([`StartConfig::state_backends`](super::StartConfig::state_backends)).
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        match &self.inner {
            Inner::Stateless => Vec::new(),
            Inner::Memory(_) => vec!["memory".to_owned()],
            #[cfg(feature = "slatedb")]
            Inner::Slate(_) => vec![SLATEDB.to_owned()],
        }
    }

    /// The durable backend, for the background check of a start.
    #[cfg(feature = "slatedb")]
    #[must_use]
    pub fn slate(&self) -> Option<&SlateDbBackend> {
        match &self.inner {
            Inner::Slate(slate) => Some(slate),
            Inner::Stateless | Inner::Memory(_) => None,
        }
    }

    /// The bytes one instance may hold unflushed, or `None` for a backend without instances,
    /// which claims nothing.
    fn bytes_per_instance(&self) -> Option<u64> {
        match &self.inner {
            Inner::Stateless | Inner::Memory(_) => None,
            #[cfg(feature = "slatedb")]
            Inner::Slate(slate) => Some(slate.max_unflushed_bytes()),
        }
    }

    /// The block cache of a durable backend.
    fn cache(&self) -> Option<&Arc<StateCache>> {
        match &self.inner {
            Inner::Stateless | Inner::Memory(_) => None,
            #[cfg(feature = "slatedb")]
            Inner::Slate(slate) => Some(slate.cache()),
        }
    }
}

/// The store of a query with durable state: that of its checkpoint, else the setting's, else the
/// default.
fn store_for<'a>(
    config: &'a Config,
    recorded: Option<&'a RecordedStore>,
) -> Result<&'a str, KrishivError> {
    let given = config.get(&STATE_STORE).and_then(ConfigValue::as_str);
    match (recorded, given) {
        (Some(found), Some(given)) if *found.store != *given => Err(KrishivStateStoreMismatch {
            given: given.to_owned(),
            checkpoint: format!("`{}`", found.checkpoint),
            found: found.store.to_string(),
        }
        .into()),
        (Some(found), _) => Ok(&found.store),
        (None, given) => Ok(given.unwrap_or(DEFAULT_STORE)),
    }
}

/// The refusal of a store this build does not have.
fn no_store(store: &str, recorded: Option<&RecordedStore>) -> KrishivError {
    let (why, way_out) = match recorded {
        Some(found) => (
            format!(
                ", in which checkpoint `{}` keeps the state,",
                found.checkpoint
            ),
            "start the query with a build that has it",
        ),
        None => (
            String::new(),
            "use a build that has it, or remove \"krishiv.state.store\"",
        ),
    };
    KrishivUnsupportedFeature {
        feature: format!("the state store `{store}`{why} in a build without it; {way_out}"),
    }
    .into()
}

/// What a plan says about running epochs again after a fall-back (S0 §5.4 step 3a). The default is
/// a plan with nothing in the way.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FallBackFacts {
    /// The first expression or operator that may give other rows on a second run.
    pub non_deterministic: Option<String>,
    /// The sources that remove their input after a commit.
    pub destructive_sources: Vec<String>,
    /// The sources that skip lost input, each with the option that allows it.
    pub lossy_sources: Vec<(String, String)>,
}

/// The stateful part of the plan a query starts with.
#[derive(Debug, Clone)]
pub struct StatePlan {
    /// The query.
    pub query: QueryId,
    /// Its stateful operators, the one nearest the sink first.
    pub operators: Vec<OperatorDescriptor>,
    /// How they pair with the checkpoint's.
    pub matching: Matching,
    /// Whether the state schemas are compared (`spark.sql.streaming.stateStore.stateSchemaCheck`).
    pub schema_check: bool,
    /// What a changed operator definition does to a restart of a Spark-API query.
    pub on_definition_change: OnDefinitionChange,
    /// The partitions of a stateful operator (`spark.sql.shuffle.partitions`). A checkpoint's
    /// count wins over it.
    pub partitions: u32,
    /// The partitions a restart changes to, over the checkpoint's count as well: each partition
    /// opens the snapshots that hold its key groups. `None` keeps the checkpoint's count. No
    /// setting of a session reaches this.
    pub repartition: Option<u32>,
    /// What stands in the way of a fall-back.
    pub fall_back: FallBackFacts,
    /// The query's sources with what they hold now; a restart compares them with the checkpoint's.
    pub sources: Vec<SourceFacts>,
}

impl StatePlan {
    /// The operators that keep state; each has one instance per partition.
    fn with_state(&self) -> usize {
        (self.operators.iter())
            .filter(|op| !op.states.is_empty())
            .count()
    }
}

/// The instances and the memory a query's state holds. Dropping it gives both back.
#[must_use = "dropping the claim gives the instances and the memory back"]
pub struct StateClaim {
    instances: InstanceReservation,
    /// The write buffers. Keeps its consumer registered.
    _bytes: Reservation,
    /// Its part in the shared block cache.
    _cache: Option<StateCacheClaim>,
}

impl fmt::Debug for StateClaim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateClaim").finish_non_exhaustive()
    }
}

/// The process-wide instance budget, with the limit of `config` if no query asked before.
#[must_use]
pub fn instance_budget(config: &Config) -> Arc<InstanceBudget> {
    let limit = config
        .get(&STATE_MAX_INSTANCES_PER_WORKER)
        .and_then(ConfigValue::as_int)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(1024);
    InstanceBudget::process(limit)
}

/// The state side of one start: the [`StartChecks`] of [`start`](super::start), then
/// [`open`](Self::open).
///
/// The checks claim what the state needs before anything is cloned or opened. A start that is
/// refused or fails to open keeps its claim here, for another try; dropping this gives it back.
pub struct StateStart {
    state: QueryState,
    plan: StatePlan,
    budget: Arc<InstanceBudget>,
    pool: Arc<dyn MemoryPool>,
    claim: Mutex<Option<StateClaim>>,
}

impl fmt::Debug for StateStart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateStart")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl StateStart {
    /// A start of `plan` on `state`. An in-run retry passes the `claim` that
    /// [`OpenState::close`] returned, so that no other query can take its place in between.
    pub fn new(
        state: QueryState,
        plan: StatePlan,
        budget: Arc<InstanceBudget>,
        pool: Arc<dyn MemoryPool>,
        claim: Option<StateClaim>,
    ) -> Self {
        Self {
            state,
            plan,
            budget,
            pool,
            claim: Mutex::new(claim),
        }
    }

    /// What removes the state that generations before `generation` left behind, over the query's
    /// checkpoint `store`; `position` is that generation's. `None` for state that is not durable.
    #[must_use]
    pub fn sweeper(
        &self,
        store: Arc<dyn CheckpointStore>,
        generation: u32,
        position: LogPosition,
    ) -> Option<Sweeper> {
        // Only a durable backend has instances.
        self.state.bytes_per_instance()?;
        let backend = self.state.backend()?;
        Some(Sweeper::new(store, backend, generation, position))
    }

    /// The partitions of the stateful operators: the count the plan changes to, else the
    /// checkpoint's, unless it has none of them.
    fn partitions(&self, manifest: Option<&Manifest>) -> u32 {
        self.plan.repartition.unwrap_or_else(|| {
            manifest
                .filter(|m| !m.operators.is_empty())
                .map_or(self.plan.partitions, |m| m.key_group_ranges)
        })
    }

    /// Claims the instances and memory of `partitions` partitions, all or nothing. A claim of
    /// that size is kept; another is given back first, so a fall-back never holds two.
    fn claim(&self, partitions: u32) -> Result<(), KrishivError> {
        let operators = self.plan.with_state();
        if operators == 0 {
            return Ok(());
        }
        if partitions == 0 || partitions > KEY_GROUPS {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "a stateful streaming query with {partitions} partitions; \
                     \"spark.sql.shuffle.partitions\" must be between 1 and {KEY_GROUPS} for it"
                ),
            }
            .into());
        }
        let Some(per_instance) = self.state.bytes_per_instance() else {
            return Ok(());
        };
        let needed = operators.saturating_mul(usize::try_from(partitions).unwrap_or(usize::MAX));
        let mut claim = self.claim.lock().unwrap_or_else(PoisonError::into_inner);
        if claim
            .as_ref()
            .is_some_and(|c| c.instances.count() == needed)
        {
            return Ok(());
        }
        *claim = None;
        let instances = self.budget.reserve(needed)?;
        let mut bytes =
            ConsumerHandle::register(Arc::clone(&self.pool), "streaming state", None).reservation();
        let per_instance = usize::try_from(per_instance).unwrap_or(usize::MAX);
        bytes.try_grow(needed.saturating_mul(per_instance))?;
        let cache = self.state.cache().map(StateCache::claim).transpose()?;
        *claim = Some(StateClaim {
            instances,
            _bytes: bytes,
            _cache: cache,
        });
        Ok(())
    }

    /// The WARN text when a Spark-API query restored state whose operators are defined otherwise in
    /// its plan; `None` without a difference or a restored checkpoint. A pipeline has none: it was
    /// refused. The run driver logs it once per start.
    #[must_use]
    pub fn definition_warning(&self, started: &Started) -> Option<String> {
        if self.plan.matching != Matching::Ordinal {
            return None;
        }
        let manifest = started.restored.as_ref()?;
        let changes = definition_changes(&manifest.operators, &self.plan.operators)?;
        Some(format!(
            "The query restored the state of checkpoint epoch {}, but its stateful operators may \
             not compute what they did then ({changes}). As in Spark, the query continues with the \
             old state. Set {} to error to refuse such a start.",
            manifest.epoch.0, STREAM_RESTORE_ON_DEFINITION_CHANGE.key
        ))
    }

    /// The WARN text when a source that may lose rows (`failOnDataLoss = false`) no longer holds
    /// the data the restored checkpoint read; `None` without one. Any other source was refused.
    /// The run driver logs it once per start.
    ///
    /// # Errors
    /// When a source cannot decode its own stored identity or offset.
    pub fn source_warning(&self, started: &Started) -> Result<Option<String>, KrishivError> {
        let Some(manifest) = started.restored.as_ref() else {
            return Ok(None);
        };
        source_warning(&self.plan.sources, manifest)
    }

    /// The operator id each plan operator restores from; `None` for a new one.
    fn restored_ids(
        &self,
        manifest: &Manifest,
    ) -> Result<Vec<Option<StateOperatorId>>, KrishivError> {
        let mut ids = vec![None; self.plan.operators.len()];
        for (id, at) in check_manifest_operators(
            &manifest.operators,
            &self.plan.operators,
            self.plan.matching,
            self.plan.schema_check,
            self.plan.on_definition_change,
        )? {
            if let Some(slot) = ids.get_mut(at) {
                *slot = Some(id);
            }
        }
        Ok(ids)
    }

    /// The slots of every plan operator, and the first one no state has had: a state the restored
    /// operator holds keeps its own, by name; another is new and starts empty.
    fn layouts(
        &self,
        ids: &[Option<StateOperatorId>],
        manifest: Option<&Manifest>,
    ) -> Result<(Vec<OperatorLayout>, u32), KrishivError> {
        let mut next = manifest.map_or(0, |m| m.next_state_slot);
        let none = BTreeMap::new();
        let layouts = (self.plan.operators.iter().zip(ids))
            .map(|(op, id)| {
                let stored = id
                    .and_then(|id| manifest?.operators.get(&id))
                    .map_or(&none, |stored| &stored.places);
                OperatorLayout::assign(op.states.keys().map(String::as_str), stored, &mut next)
            })
            .collect::<Result<_, _>>()?;
        Ok((layouts, next))
    }

    /// Every instance to open: each operator with state over the partitions' key groups, with the
    /// snapshots it restores. An operator that had state must have its snapshots.
    fn openings<'m>(
        &self,
        ids: &[(StateOperatorId, bool)],
        partitions: u32,
        manifest: Option<&'m Manifest>,
    ) -> Result<Vec<Opening<'m>>, KrishivError> {
        if let Some(manifest) = manifest {
            check_snapshots(manifest)?;
        }
        let mut openings = Vec::new();
        for (op, (id, restored)) in self.plan.operators.iter().zip(ids) {
            if op.states.is_empty() {
                continue;
            }
            let from = manifest.filter(|m| {
                let stored = m.operators.get(id).filter(|_| *restored);
                stored.is_some_and(|stored| !stored.descriptor.states.is_empty())
            });
            for p in 0..partitions {
                let groups = key_group_range(p, partitions);
                let from = from
                    .map(|m| snapshots_of(m, *id, &groups))
                    .transpose()?
                    .unwrap_or_default();
                openings.push(Opening {
                    ns: StateNamespace {
                        query: self.plan.query,
                        operator: *id,
                    },
                    groups,
                    from,
                });
            }
        }
        Ok(openings)
    }

    /// The ids of the plan's operators under a start, and its partition count, claimed.
    fn assigned(&self, manifest: Option<&Manifest>) -> Result<Assigned, KrishivError> {
        let partitions = self.partitions(manifest);
        // The checks claimed this already, unless the caller skipped them.
        self.claim(partitions)?;
        let (stored, mut next) = match manifest {
            Some(m) => (self.restored_ids(m)?, m.next_operator_id),
            None => (vec![None; self.plan.operators.len()], 0),
        };
        let (layouts, next_state_slot) = self.layouts(&stored, manifest)?;
        let mut ids = Vec::with_capacity(stored.len());
        for id in stored {
            ids.push(if let Some(id) = id {
                (id, true)
            } else {
                let id = StateOperatorId(next);
                next = next.checked_add(1).ok_or_else(|| InternalError {
                    message: "the query has used every state operator id".to_owned(),
                })?;
                (id, false)
            });
        }
        Ok(Assigned {
            ids,
            layouts,
            next,
            next_state_slot,
            partitions,
        })
    }

    /// What the run must say when a restart kept the checkpoint's partition count.
    fn partitions_kept(&self, partitions: u32) -> Option<PartitionsKept> {
        let kept = self.plan.repartition.is_none() && partitions != self.plan.partitions;
        kept.then_some(PartitionsKept {
            configured: self.plan.partitions,
            checkpointed: partitions,
        })
    }

    /// Assigns the state of a start that passed its checks to the plan's operators, which open it
    /// themselves ([`StreamStateOp::local_state`](crate::operator::StreamStateOp::local_state)):
    /// each one's id, the slots of its states and the snapshots it restores. Nothing is opened here.
    ///
    /// The claim moves into the [`StateAssignment`], which must live until the operators closed
    /// their state.
    ///
    /// # Errors
    /// When the instances do not fit the process's budget, when the restored manifest lacks a
    /// snapshot of a restored operator, or when the query has used every operator id.
    pub fn assign(&self, started: &Started) -> Result<StateAssignment, KrishivError> {
        let manifest = started.restored.as_ref();
        let Assigned {
            ids,
            layouts,
            next,
            next_state_slot,
            partitions,
        } = self.assigned(manifest)?;
        let mut operators: Vec<AssignedState> = (ids.iter().zip(layouts))
            .zip(&self.plan.operators)
            .map(|(((id, restored), layout), descriptor)| {
                let stored = manifest
                    .filter(|_| *restored)
                    .and_then(|m| m.operators.get(id));
                AssignedState {
                    id: *id,
                    descriptor: descriptor.clone(),
                    new_states: (descriptor.states.keys())
                        .filter(|name| stored.is_none_or(|op| !op.places.contains_key(*name)))
                        .cloned()
                        .collect(),
                    layout,
                    restore: manifest.map(|m| RestoreFrom {
                        epoch: m.epoch,
                        snapshots: Vec::new(),
                    }),
                }
            })
            .collect();
        let backend = self.state.backend();
        let mut claim = None;
        if backend.is_some() {
            for opening in self.openings(&ids, partitions, manifest)? {
                let id = opening.ns.operator;
                let Some(op) = operators.iter_mut().find(|op| op.id == id) else {
                    continue;
                };
                let Some(restore) = &mut op.restore else {
                    continue;
                };
                for from in opening.from {
                    // Both are in the order of the key groups, so a snapshot that several
                    // partitions share comes up again right after itself.
                    if restore.snapshots.last() != Some(from) {
                        restore.snapshots.push(from.clone());
                    }
                }
            }
            claim = self
                .claim
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
        }
        Ok(StateAssignment {
            operators,
            next_operator_id: next,
            next_state_slot,
            partitions,
            partitions_kept: self.partitions_kept(partitions),
            backend,
            claim,
        })
    }

    /// Takes back the claim of an assignment whose run ended, for an in-run retry on this start.
    pub fn give_back(&self, claim: Option<StateClaim>) {
        if claim.is_some() {
            *self.claim.lock().unwrap_or_else(PoisonError::into_inner) = claim;
        }
    }

    /// Opens the state of a start that passed its checks: from its restored manifest, or empty.
    /// The claim moves into the [`OpenState`].
    ///
    /// # Errors
    /// The backend's error, after the instances already opened were closed. The claim stays here,
    /// so a retry on this start cannot lose its place to another query. Opens cut short by the
    /// error end in the background: until they do, the process may hold up to 16 instances more
    /// than it counts once the claim is given back. After [`OpenState::close`] the count is exact.
    pub async fn open(&self, started: &Started) -> Result<OpenState, KrishivError> {
        let manifest = started.restored.as_ref();
        let Assigned {
            ids,
            layouts,
            next,
            next_state_slot,
            partitions,
        } = self.assigned(manifest)?;

        let mut state = OpenState {
            handles: BTreeMap::new(),
            operators: ids.iter().map(|(id, _)| *id).collect(),
            layouts,
            next_operator_id: next,
            next_state_slot,
            partitions,
            partitions_kept: self.partitions_kept(partitions),
            claim: None,
        };
        if let Some(backend) = self.state.backend() {
            let openings = self.openings(&ids, partitions, manifest)?;
            state.claim = self
                .claim
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            let slots: BTreeMap<_, _> = (state.operators.iter().zip(&state.layouts))
                .map(|(id, layout)| (*id, layout.slots()))
                .collect();
            let no_slots = StateSlots::default();
            let mut opened = futures::stream::iter(&openings)
                .map(|o| {
                    let from: Vec<_> = o.from.iter().copied().cloned().collect();
                    let (backend, slots) =
                        (&backend, slots.get(&o.ns.operator).unwrap_or(&no_slots));
                    async move {
                        let restore = manifest.map(|m| Restore {
                            epoch: m.epoch,
                            snapshots: &from,
                        });
                        let groups = o.groups.clone();
                        (backend.open(&o.ns, started.generation, groups, slots, restore)).await
                    }
                })
                .buffered(OPEN_AT_ONCE);
            let mut failed = None;
            for o in &openings {
                match opened.next().await {
                    Some(Ok(handle)) => {
                        state.handles.entry(o.ns.operator).or_default().push(handle);
                    }
                    Some(Err(e)) => {
                        failed = Some(e);
                        break;
                    }
                    None => break,
                }
            }
            drop(opened);
            if let Some(e) = failed {
                let claim = state.close().await;
                *self.claim.lock().unwrap_or_else(PoisonError::into_inner) = claim;
                return Err(e);
            }
        }
        Ok(state)
    }
}

/// The operators' ids of a start (`true`: restored) and their layouts, in the plan's order, the next free id and
/// slot, and the partition count.
struct Assigned {
    ids: Vec<(StateOperatorId, bool)>,
    layouts: Vec<OperatorLayout>,
    next: u32,
    next_state_slot: u32,
    partitions: u32,
}

/// The state of one operator of the plan under a start ([`StateStart::assign`]).
#[derive(Clone, Debug)]
pub struct AssignedState {
    /// Its id, the restored one or a new one.
    pub id: StateOperatorId,
    /// What it keeps.
    pub descriptor: OperatorDescriptor,
    /// The slots of its states.
    pub layout: OperatorLayout,
    /// Its states that the restored manifest does not have: they start empty.
    pub new_states: Vec<String>,
    /// Its snapshots in the restored manifest, one per partition, none when it had no state; `None`
    /// when no checkpoint was restored.
    pub restore: Option<RestoreFrom>,
}

/// The state of a start for operators that open their own.
#[derive(Debug)]
pub struct StateAssignment {
    /// The plan's operators, the one nearest the sink first.
    pub operators: Vec<AssignedState>,
    /// The next id to give, for the manifest.
    pub next_operator_id: u32,
    /// The next state slot to give, for the manifest.
    pub next_state_slot: u32,
    /// The partition count the run uses: [`StatePlan::repartition`], else the checkpoint's, else
    /// the plan's.
    pub partitions: u32,
    /// Set when the checkpoint's partition count won over the configured one.
    pub partitions_kept: Option<PartitionsKept>,
    /// Where the state lives; `None` for a query that keeps none.
    pub backend: Option<Arc<dyn StateBackend>>,
    /// The instances and memory the state may use. Held until the operators closed their state.
    pub claim: Option<StateClaim>,
}

impl StateAssignment {
    /// The assignment of a query that keeps no state.
    #[must_use]
    pub fn stateless() -> Self {
        Self {
            operators: Vec::new(),
            next_operator_id: 0,
            next_state_slot: 0,
            partitions: 1,
            partitions_kept: None,
            backend: None,
            claim: None,
        }
    }
}

/// One instance to open.
struct Opening<'m> {
    ns: StateNamespace,
    groups: Range<u32>,
    /// In the order of their key groups; empty for a state that starts empty.
    from: Vec<&'m StateSnapshot>,
}

/// Refuses a manifest in which a state of a stored operator does not have exactly one snapshot over
/// the key groups of each of the checkpoint's partitions. An instance opened over a gap would start
/// empty, and one opened from two snapshots of a key group could mix their rows.
fn check_snapshots(manifest: &Manifest) -> Result<(), KrishivError> {
    if manifest.operators.is_empty() {
        return Ok(());
    }
    let epoch = manifest.epoch.0;
    let stored = manifest.key_group_ranges;
    if stored == 0 || stored > KEY_GROUPS {
        return Err(InternalError {
            message: format!("the checkpoint of epoch {epoch} has {stored} state partitions"),
        }
        .into());
    }
    for (id, operator) in &manifest.operators {
        // An operator without a state has no snapshot.
        let partitions = if operator.descriptor.states.is_empty() {
            0
        } else {
            stored
        };
        for p in 0..partitions {
            snapshot_of(manifest, *id, &key_group_range(p, stored))?;
        }
        // Every partition has one, so any more are doubled or over other key groups.
        let held = manifest.state.get(id).map_or(0, Vec::len);
        if held > partitions as usize {
            return Err(InternalError {
                message: format!(
                    "the checkpoint of epoch {epoch} has {held} state snapshots of operator {} for \
                     {partitions} state partitions",
                    id.0
                ),
            }
            .into());
        }
    }
    Ok(())
}

/// The snapshots in `manifest` of state `name` of operator `id` that hold key groups of `groups`, in
/// the order of their key groups: the one over exactly `groups` when the partition count did not
/// change. [`check_snapshots`] has passed the manifest.
fn snapshots_of<'m>(
    manifest: &'m Manifest,
    id: StateOperatorId,
    groups: &Range<u32>,
) -> Result<Vec<&'m StateSnapshot>, KrishivError> {
    let stored = manifest.key_group_ranges;
    (0..stored)
        .map(|p| key_group_range(p, stored))
        .filter(|held| held.start < groups.end && held.end > groups.start)
        .map(|held| snapshot_of(manifest, id, &held))
        .collect()
}

/// The snapshot in `manifest` of operator `id` over exactly `groups`.
fn snapshot_of<'m>(
    manifest: &'m Manifest,
    id: StateOperatorId,
    groups: &Range<u32>,
) -> Result<&'m StateSnapshot, KrishivError> {
    manifest
        .state
        .get(&id)
        .into_iter()
        .flatten()
        .find(|s| s.groups == *groups)
        .ok_or_else(|| {
            InternalError {
                message: format!(
                    "the checkpoint of epoch {} has no state snapshot of operator {} for key groups \
                     {}..{}",
                    manifest.epoch.0,
                    id.0,
                    groups.start,
                    groups.end
                ),
            }
            .into()
        })
}

impl FallBackFacts {
    /// Refuses a fall-back to the checkpoint of `epoch` when the epochs after it might not give the
    /// same rows again (S0 §5.4 step 3a (ii), (iv) and (v)).
    pub(crate) fn check(&self, epoch: EpochId, cleaned_past: bool) -> Result<(), KrishivError> {
        let refuse = |why: String| Err(cannot_fall_back(epoch, &why));
        if let Some(what) = &self.non_deterministic {
            return refuse(format!("`{what}` can give other rows when it runs again"));
        }
        if cleaned_past && let Some(source) = self.destructive_sources.first() {
            return refuse(format!(
                "the source `{source}` may have removed its input after that epoch"
            ));
        }
        if let Some((source, option)) = self.lossy_sources.first() {
            return refuse(format!(
                "the source `{source}` skips lost input (option `{option}`)"
            ));
        }
        Ok(())
    }
}

/// The refusal of a fall-back whose replay could give other results than the lost epochs did
/// (S0 §5.4 step 3a).
fn cannot_fall_back(epoch: EpochId, why: &str) -> KrishivError {
    InternalError {
        message: format!(
            "the checkpoint of epoch {} is the newest usable one, but the query cannot fall back \
             to it: {why}",
            epoch.0
        ),
    }
    .into()
}

impl StartChecks for StateStart {
    /// The sources, the plan check of D1 and D2, then the claim for the checkpoint's partition
    /// count.
    fn check_plan(&self, manifest: &Manifest) -> Result<(), KrishivError> {
        check_sources(&self.plan.sources, manifest)?;
        let ids = self.restored_ids(manifest)?;
        // Before any state is opened: the slots may be used up.
        self.layouts(&ids, Some(manifest))?;
        let ids: Vec<_> = ids
            .into_iter()
            // A new operator restores nothing, so its id does not matter here.
            .map(|id| (id.unwrap_or(StateOperatorId(u32::MAX)), id.is_some()))
            .collect();
        // Before `openings`, whose length the claim bounds.
        let partitions = self.partitions(Some(manifest));
        self.claim(partitions)?;
        self.openings(&ids, partitions, Some(manifest)).map(drop)
    }

    fn check_fresh(&self) -> Result<(), KrishivError> {
        check_plan_names(&self.plan.operators)?;
        self.layouts(&vec![None; self.plan.operators.len()], None)?;
        self.claim(self.partitions(None))
    }

    fn check_fall_back(&self, restored: &Manifest, cleaned_past: bool) -> Result<(), KrishivError> {
        self.plan.fall_back.check(restored.epoch, cleaned_past)?;
        let refuse = |why: String| Err(cannot_fall_back(restored.epoch, &why));
        let stored = restored.key_group_ranges;
        if let Some(asked) = self.plan.repartition
            && asked != stored
            && !restored.operators.is_empty()
        {
            return refuse(format!(
                "the start also changes its {stored} state partitions to {asked}; start it with \
                 {stored} first"
            ));
        }
        let ids = self.restored_ids(restored)?;
        if let Some((op, _)) = (self.plan.operators.iter().zip(&ids)).find(|(_, id)| id.is_none()) {
            return refuse(format!(
                "the stateful operator `{}` is new",
                op.kind.spark_name()
            ));
        }
        let dropped = (restored.operators.iter()).find(|(id, _)| !ids.contains(&Some(**id)));
        if let Some((_, op)) = dropped {
            return refuse(format!(
                "the stateful operator `{}` is no longer in the query",
                op.descriptor.kind.spark_name()
            ));
        }
        Ok(())
    }

    fn ancestry_depth(&self, snapshot: &StateSnapshot) -> Option<u16> {
        match &self.state.inner {
            Inner::Stateless | Inner::Memory(_) => {
                let _ = snapshot;
                None
            }
            #[cfg(feature = "slatedb")]
            Inner::Slate(_) => SlateDbBackend::ancestry_depth(snapshot),
        }
    }

    async fn verify(
        &self,
        snapshot: &StateSnapshot,
        depth: VerifyDepth,
    ) -> Result<(), VerifyError> {
        match self.state.backend() {
            Some(backend) => backend.verify(snapshot, depth).await,
            None => Err(VerifyError::Store(
                InternalError {
                    message: format!(
                        "a stateless query was asked to check the state of operator {}",
                        snapshot.namespace.operator.0
                    ),
                }
                .into(),
            )),
        }
    }
}

/// A checkpoint kept its partition count over the configured one, which only
/// [`StatePlan::repartition`] changes. Reported once per start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionsKept {
    /// `spark.sql.shuffle.partitions` now.
    pub configured: u32,
    /// The checkpoint's count, which is used.
    pub checkpointed: u32,
}

/// Open handles by operator, in partition order.
type OpenHandles = BTreeMap<StateOperatorId, Vec<Box<dyn StateHandle>>>;

/// A query's open state.
pub struct OpenState {
    /// The handles of each operator with state, by partition. Declared before `claim`, so that they
    /// drop first.
    pub handles: OpenHandles,
    /// The id of each plan operator, in plan order.
    pub operators: Vec<StateOperatorId>,
    /// Where each plan operator's states are in its handles, in plan order.
    pub layouts: Vec<OperatorLayout>,
    /// The first id no operator has had.
    pub next_operator_id: u32,
    /// The first slot no state has had: the `next_state_slot` of this run's manifests.
    pub next_state_slot: u32,
    /// The partitions of a stateful operator.
    pub partitions: u32,
    /// Set when the checkpoint's partition count overrode the configured one.
    pub partitions_kept: Option<PartitionsKept>,
    claim: Option<StateClaim>,
}

impl fmt::Debug for OpenState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenState")
            .field("operators", &self.operators)
            .field("partitions", &self.partitions)
            .finish_non_exhaustive()
    }
}

impl OpenState {
    /// Closes the handles still here and returns the claim, for an in-run retry to keep. A query
    /// that ends drops it.
    pub async fn close(self) -> Option<StateClaim> {
        let handles = self.handles.into_values().flatten();
        futures::future::join_all(handles.map(StateHandle::close)).await;
        self.claim
    }

    /// Takes the claim, for a caller that moves the handles into tasks. It must outlive them.
    pub fn take_claim(&mut self) -> Option<StateClaim> {
        self.claim.take()
    }
}

#[cfg(test)]
mod tests;
