// SPDX-License-Identifier: Apache-2.0
//! `run_query` with a stateful operator: a running sum over the memory state backend.

use std::sync::Arc;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt as _};
use krishiv_common::error::ErrorClass;
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::encode_key;
use krishiv_state::{InstanceBudget, KeyGroup, KeyRef, StateHandle, StateSlot};
#[cfg(all(feature = "slatedb", feature = "test-store"))]
use krishiv_state::{StateNamespace, StateSlots};
use krishiv_types::batch::Batch;
use krishiv_types::stream::EpochId;
use krishiv_types::{DataType, StructField};

use super::*;
use crate::StreamTaskContext;
use crate::log_entry::EntryBody;
use crate::lower::{StageState, StatefulStage};
use crate::manifest::Manifest;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::plan_check::{Matching, OnDefinitionChange, OperatorDescriptor, OperatorKind};
use crate::recovery::{FallBackFacts, QueryState, StatePlan, StateStart};
use crate::released::ReleasedThrough;
use crate::state_layout::open_state;

/// A sum of the rows seen so far, one output row at each barrier.
struct RunningSum {
    state: StageState,
    schema: SchemaRef,
}

struct SumState {
    handle: Box<dyn StateHandle>,
    released: ReleasedThrough,
    total: i64,
    emitted: Option<EpochId>,
}

fn key() -> Bytes {
    encode_key(KeyGroup::new(0).unwrap(), StateSlot(0), b"sum")
}

impl StreamStateOp for RunningSum {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        async move {
            let StageState {
                operator,
                backend,
                layout,
                restore,
            } = &self.state;
            let handle = open_state(&**backend, ctx, *operator, layout, restore.as_ref()).await?;
            let key = key();
            let stored = handle
                .multi_get(&[KeyRef(&key)], EpochId(u64::MAX))
                .await?
                .remove(0);
            let total = stored.map_or(0, |v| i64::from_be_bytes(v.as_ref().try_into().unwrap()));
            Ok(Box::new(SumState {
                handle,
                released: ctx.released.clone(),
                total,
                emitted: None,
            }) as LocalState)
        }
        .boxed()
    }

    fn prefetch<'a>(
        &'a self,
        _: u32,
        _: &'a Batch,
        _: usize,
        _: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        async { Ok(PrefetchStep::Ready) }.boxed()
    }

    fn process(&self, _: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let local = local.downcast_mut::<SumState>().unwrap();
        local.total += values(&[batch.data().clone()]).iter().sum::<i64>();
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        async move {
            let EmitTrigger::Barrier(barrier) = trigger else {
                return Ok(EmitStep::Done(None));
            };
            let local = local.downcast_mut::<SumState>().unwrap();
            if local.emitted != Some(barrier.epoch) {
                local.emitted = Some(barrier.epoch);
                return Ok(EmitStep::Batch(Batch::new(rows(&[local.total]))));
            }
            let total = Bytes::copy_from_slice(&local.total.to_be_bytes());
            local.handle.put(key(), total);
            let snapshot = local
                .released
                .commit(&mut *local.handle, barrier.epoch)
                .await?;
            Ok(EmitStep::Done(match barrier.kind {
                BarrierKind::Checkpoint => Some(vec![snapshot]),
                BarrierKind::EpochOnly => None,
            }))
        }
        .boxed()
    }

    fn spill<'a>(
        &'a self,
        _: &'a StreamTaskContext,
        _: usize,
        _: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        async { Ok(0) }.boxed()
    }
}

fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor::new(
        OperatorKind::StateStoreSave,
        vec![],
        vec![StructField::new("sum", DataType::Long, false)],
    )
}

/// What outlives one run: the state backend and what a start reserves from.
pub(super) struct Process {
    pub(super) state: QueryState,
    pub(super) budget: Arc<InstanceBudget>,
    pub(super) pool: Arc<dyn MemoryPool>,
    pub(super) facts: FallBackFacts,
    /// `krishiv.stream.minEpochsToRetain`; `None` leaves the default.
    pub(super) retain: Option<u32>,
}

impl Process {
    pub(super) fn new() -> Self {
        Self::with(QueryState::memory(), 1)
    }

    /// Durable state over an in-memory object store, in a process that may hold `instances`.
    #[cfg(all(feature = "slatedb", feature = "test-store"))]
    pub(super) fn durable(instances: usize) -> Self {
        Self::durable_over(Arc::new(object_store::memory::InMemory::new()), instances)
    }

    /// The same over `store`.
    #[cfg(all(feature = "slatedb", feature = "test-store"))]
    pub(super) fn durable_over(
        store: Arc<dyn object_store::ObjectStore>,
        instances: usize,
    ) -> Self {
        use krishiv_state::slate::{SlateDbBackend, SlateDbOptions, StateStore};
        let backend = SlateDbBackend::new(
            StateStore::for_tests(store),
            object_store::path::Path::from("q"),
            &SlateDbOptions {
                block_cache_bytes: 1 << 20,
                max_unflushed_bytes: 1 << 23,
                ..SlateDbOptions::default()
            },
        );
        Self::with(QueryState::slatedb(backend), instances)
    }

    fn with(state: QueryState, instances: usize) -> Self {
        Self {
            state,
            budget: InstanceBudget::new(instances),
            pool: TreePool::new(&MemoryConfig {
                limit: Some(1 << 28),
                ..MemoryConfig::default()
            }),
            facts: FallBackFacts::default(),
            retain: None,
        }
    }

    fn checks(&self) -> StateStart {
        let plan = StatePlan {
            query: QueryId(7),
            operators: vec![descriptor()],
            matching: Matching::Ordinal,
            schema_check: true,
            on_definition_change: OnDefinitionChange::Spark,
            partitions: 1,
            repartition: None,
            fall_back: self.facts.clone(),
            sources: Vec::new(),
        };
        StateStart::new(
            self.state.clone(),
            plan,
            Arc::clone(&self.budget),
            Arc::clone(&self.pool),
            None,
        )
    }

    /// One `AvailableNow` run of `query` with the running sum above its projection. Returns the
    /// warnings.
    pub(super) async fn run(
        &self,
        query: &Query,
        calls: &Arc<Calls>,
        tasks: u32,
    ) -> std::result::Result<Vec<String>, KrishivError> {
        let mut run = query.run(calls.sink(), StreamTrigger::AvailableNow);
        run.parallelism = tasks;
        run.key_group_ranges = tasks;
        run.start.state_backends = self.state.names();
        if let Some(retain) = self.retain {
            let key = "krishiv.stream.minEpochsToRetain".to_owned();
            run.settings.insert(key, retain.to_string());
        }
        let schema = rows(&[]).schema();
        let out = Arc::clone(&schema);
        run.lowered = run.lowered.then(
            StatefulStage {
                name: "RunningSum",
                descriptor: descriptor(),
                order_dependent: None,
                keys: Some(Vec::new()),
                build: Arc::new(move |state| {
                    Ok(Arc::new(RunningSum {
                        state,
                        schema: Arc::clone(&out),
                    }) as Arc<dyn StreamStateOp>)
                }),
            },
            schema,
        );
        let env = Env::default();
        run_query(run, &self.checks(), &env, |_| {}).await?;
        Ok(env.warns.into_inner().unwrap())
    }
}

pub(super) async fn newest_manifest(query: &Query) -> Manifest {
    let log = CheckpointLog::new(query.root.clone(), WriterId::random());
    let view = log.view().await.unwrap();
    view.entries()
        .filter_map(|(_, entry)| match &entry.unwrap().body {
            Ok(EntryBody::Checkpoint(manifest)) => Some(Manifest::clone(manifest)),
            _ => None,
        })
        .max_by_key(|manifest| manifest.epoch)
        .unwrap()
}

/// The total of the last epoch the sink got.
fn last_total(calls: &Calls) -> i64 {
    calls.seen().last().unwrap().1[0]
}

async fn continues_from_its_state(process: Process) {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    query.source.add(rows(&[1, 2, 3])).unwrap();
    process.run(&query, &calls, 1).await.unwrap();
    assert_eq!(last_total(&calls), 6);

    let manifest = newest_manifest(&query).await;
    assert_eq!(manifest.next_operator_id, 1);
    assert_eq!(manifest.operators.len(), 1);
    assert_eq!(manifest.state.len(), 1);

    query.source.add(rows(&[10])).unwrap();
    let fresh = Arc::new(Calls::default());
    process.run(&query, &fresh, 1).await.unwrap();
    // A lost state would give 10.
    assert_eq!(last_total(&fresh), 16);
    assert_eq!(newest_manifest(&query).await.next_operator_id, 1);
    assert_eq!((process.budget.reserved(), process.pool.reserved()), (0, 0));
}

#[tokio::test]
async fn a_restarted_query_continues_from_its_state() {
    continues_from_its_state(Process::new()).await;
}

/// The budget has room for one claim, so the second run needs the first one's back.
#[cfg(all(feature = "slatedb", feature = "test-store"))]
#[tokio::test]
async fn a_restarted_query_continues_from_its_durable_state_and_claims_it_again() {
    continues_from_its_state(Process::durable(1)).await;
}

#[cfg(all(feature = "slatedb", feature = "test-store"))]
#[tokio::test]
async fn a_run_whose_state_exceeds_the_instance_limit_is_refused() {
    let query = Query::new();
    query.source.add(rows(&[1])).unwrap();
    let error = Process::durable(0)
        .run(&query, &Arc::new(Calls::default()), 1)
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivStateInstanceLimit);
}

#[tokio::test]
async fn a_stateful_query_in_more_than_one_task_is_refused() {
    let query = Query::new();
    let process = Process::new();
    query.source.add(rows(&[1])).unwrap();
    let error = process
        .run(&query, &Arc::new(Calls::default()), 2)
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(matches!(
        query.end(0).await.reason,
        EndReason::Failed { .. }
    ));
    assert_eq!(process.budget.reserved(), 0);
}

/// State of an older generation that no checkpoint names, as a killed attempt leaves it, is gone
/// after the next run, however short that is.
#[cfg(all(feature = "slatedb", feature = "test-store"))]
#[tokio::test]
async fn a_short_run_removes_the_state_of_a_dead_attempt() {
    use futures::TryStreamExt as _;
    use krishiv_state::StateOperatorId;
    use krishiv_state::slate::{SlateDbBackend, SlateDbOptions, StateStore};
    use object_store::ObjectStore as _;

    let files = Arc::new(object_store::memory::InMemory::new());
    let backend = SlateDbBackend::new(
        StateStore::for_tests(Arc::<object_store::memory::InMemory>::clone(&files)),
        object_store::path::Path::from("q"),
        &SlateDbOptions {
            block_cache_bytes: 1 << 20,
            max_unflushed_bytes: 1 << 23,
            ..SlateDbOptions::default()
        },
    );
    let process = Process::with(QueryState::slatedb(backend), 1);
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    query.source.add(rows(&[1, 2, 3])).unwrap();
    process.run(&query, &calls, 1).await.unwrap();

    let paths = || async {
        let found: Vec<_> = files.list(None).try_collect().await.unwrap();
        let paths = found.into_iter().map(|o| o.location.to_string());
        paths.collect::<BTreeSet<String>>()
    };
    let before = paths().await;
    let namespace = StateNamespace {
        query: QueryId(7),
        operator: StateOperatorId(0),
    };
    let slots = StateSlots::new([StateSlot(0)], []);
    let dead = process.state.backend().unwrap();
    let mut dead = dead
        .open(&namespace, 0, 0..4096, &slots, None)
        .await
        .unwrap();
    dead.put(key(), Bytes::from_static(b"12345678"));
    dead.commit_epoch(EpochId(0)).await.unwrap();
    dead.close().await;
    let left: Vec<String> = paths().await.difference(&before).cloned().collect();
    assert!(!left.is_empty());

    query.source.add(rows(&[10])).unwrap();
    process.run(&query, &calls, 1).await.unwrap();
    assert_eq!(last_total(&calls), 16);
    let after = paths().await;
    let kept: Vec<&String> = left.iter().filter(|p| after.contains(*p)).collect();
    assert!(kept.is_empty(), "{kept:?}");
}
