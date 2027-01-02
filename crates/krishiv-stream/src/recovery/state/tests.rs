// SPDX-License-Identifier: Apache-2.0
//! Tests of the state side of a start (design 0.4-DS, DS-1): the backend that follows from the
//! checkpoint location, the claim on instances and memory, the partition count of a restart, and
//! commit, close and restore over a real [`start`]. The durable ones need `slatedb` and
//! `test-store`.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use krishiv_exec::rows::norm_key::state_name;
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_state::{KeyGroup, KeyRef, StateCache, StateSlot};
use krishiv_types::stream::EpochId;
use krishiv_types::{DataType, StructField};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore as _, ObjectStoreExt as _, PutPayload};

use super::*;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_level::CHECKPOINT_LEVEL;
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;
use crate::log_entry::{EntryBody, EntryHeader, StartBody};
use crate::manifest::tests::{place, sample};
use crate::plan_check::{LINEAGE_VERSION, OperatorKind, StoredOperator};
use crate::record::tests::one_source_record;
use crate::record::{RecordHeader, encode_record, record_path};
use crate::recovery::source_check::tests::{Broker, store_facts};
use crate::recovery::{StartConfig, WriterClaim, start};

const W: WriterId = WriterId([9; 16]);
const MIB: usize = 1 << 20;

fn pool(limit: usize) -> Arc<dyn MemoryPool> {
    TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    })
}

fn aggregate() -> OperatorDescriptor {
    OperatorDescriptor::new(
        OperatorKind::StateStoreSave,
        vec![StructField::new("k", DataType::String, true)],
        vec![StructField::new("count", DataType::Long, false)],
    )
    .with_lineage(7)
}

fn plan(partitions: u32) -> StatePlan {
    StatePlan {
        query: sample().query_id,
        operators: vec![aggregate()],
        matching: Matching::Ordinal,
        schema_check: true,
        on_definition_change: OnDefinitionChange::Spark,
        partitions,
        fall_back: FallBackFacts::default(),
        sources: Vec::new(),
    }
}

/// [`plan`] whose operator has the further state `added`.
fn plan_with_added_state(partitions: u32) -> StatePlan {
    let mut plan = plan(partitions);
    let states = &mut plan.operators[0].states;
    let schemas = states[OperatorDescriptor::DEFAULT_STATE].clone();
    states.insert("added".to_owned(), schemas);
    plan
}

fn stateless_plan() -> StatePlan {
    StatePlan {
        operators: Vec::new(),
        ..plan(4)
    }
}

/// The start configuration of a query whose state is `state`.
fn config(state: &QueryState) -> StartConfig {
    StartConfig {
        on_corrupt_checkpoint: crate::generation::OnCorruptCheckpoint::Previous,
        verify_state: VerifyDepth::Structure,
        max_failed_starts: 100,
        max_ancestors: 64,
        destructive_hold_back: false,
        state_format_version: 1,
        state_backends: state.names(),
        key_group_hash: 1,
        key_groups: 4096,
        plan_features: krishiv_plan_codec::ReaderFeatures::all(),
        sources: crate::source_ids::PlanSources::Unnamed(1),
        started_at_ms: 1_765_000_000_000,
        claim: WriterClaim::default(),
    }
}

/// A checkpoint log with the root it is in.
struct TestLog {
    log: CheckpointLog,
    root: CheckpointRoot,
}

impl std::ops::Deref for TestLog {
    type Target = CheckpointLog;

    fn deref(&self) -> &CheckpointLog {
        &self.log
    }
}

/// Appends the checkpoint `m` with its epoch record after the head of the log, as the coordinator does; a log without
/// entries gets the `start` of `m`'s generation first.
async fn append(log: &TestLog, m: &Manifest) {
    let view = log.view().await.unwrap();
    let (slot, head) = match (view.head_slot(), view.head().unwrap()) {
        (Some(slot), Some(head)) => (slot, head.clone()),
        _ => {
            let start = EntryHeader::start(None, None, m.generation);
            let body = EntryBody::Start(StartBody {
                update_id: None,
                expected_checkpoint: None,
                checkpoint_level: CHECKPOINT_LEVEL,
            });
            assert!(log.create_entry(0, &start, &body).await.unwrap());
            let restore = crate::generation::GenerationRestore {
                restored_from: None,
                fall_back: None,
                sources: one_source_record(0).sources,
                next_source_id: 1,
            };
            log.create_restore(m.generation, &restore).await.unwrap();
            (0, start)
        }
    };
    // The first epoch of the run whose `start` is the head.
    let bytes = encode_record(
        &one_source_record(m.epoch.0),
        &RecordHeader::new(slot, None),
        W,
    )
    .unwrap();
    log.root.create(&record_path(m.epoch), bytes).await.unwrap();
    let header = EntryHeader::checkpoint(&head, None, m.generation, m.epoch);
    let body = EntryBody::Checkpoint(Box::new(m.clone()));
    assert!(log.create_entry(slot + 1, &header, &body).await.unwrap());
}

/// An empty checkpoint that already has its `metadata` file.
async fn log() -> TestLog {
    let store = Arc::new(InMemory::new());
    store
        .put(&Path::from("q/metadata"), PutPayload::from_static(b"{}"))
        .await
        .unwrap();
    let root = CheckpointRoot::new(store as _, Path::from("q"));
    TestLog {
        log: CheckpointLog::new(root.clone(), W),
        root,
    }
}

/// The manifest of `epoch`, holding `snapshots` of the plan's one operator (none: a query that
/// had no stateful operator).
fn manifest(
    epoch: u64,
    generation: u32,
    partitions: u32,
    snapshots: Vec<StateSnapshot>,
) -> Manifest {
    let mut m = sample();
    m.epoch = EpochId(epoch);
    m.generation = generation;
    m.key_group_ranges = partitions;
    m.operators = BTreeMap::new();
    m.state = BTreeMap::new();
    m.next_operator_id = 0;
    m.next_state_slot = 0;
    if !snapshots.is_empty() {
        m.operators.insert(
            StateOperatorId(0),
            StoredOperator {
                ordinal: 0,
                lineage_version: LINEAGE_VERSION,
                descriptor: aggregate(),
                places: BTreeMap::from([(OperatorDescriptor::DEFAULT_STATE.to_owned(), place(0))]),
                ttl: None,
            },
        );
        m.state.insert(StateOperatorId(0), snapshots);
        m.next_operator_id = 1;
        m.next_state_slot = 1;
    }
    m
}

/// Memory snapshots of the plan's operator over `partitions` ranges, never committed anywhere.
fn made_up(partitions: u32) -> Vec<StateSnapshot> {
    (0..partitions)
        .map(|p| {
            let ns = StateNamespace {
                query: sample().query_id,
                operator: StateOperatorId(0),
            };
            StateSnapshot::new(
                ns,
                key_group_range(p, partitions),
                EpochId(1),
                "memory",
                1,
                b"h",
            )
        })
        .collect()
}

fn class<T>(r: &Result<T, KrishivError>) -> Option<ErrorClass> {
    r.as_ref().err().map(KrishivError::error_class)
}

fn message<T>(r: Result<T, KrishivError>) -> String {
    r.err().map(|e| e.to_string()).unwrap_or_default()
}

/// The key each partition of `open` writes in the state at `slot`: one in its first key group.
fn key_of(p: u32, partitions: u32, slot: StateSlot) -> bytes::Bytes {
    let first = KeyGroup::new(key_group_range(p, partitions).start).unwrap();
    krishiv_state::key::encode_key(first, slot, b"k")
}

/// The slots of the states of operator `id`, in the order of their names.
fn slots_of(open: &OpenState, id: StateOperatorId) -> Vec<StateSlot> {
    let at = open.operators.iter().position(|o| *o == id).unwrap();
    open.layouts[at].states.values().map(|p| p.slot).collect()
}

/// Writes one row per partition and state, commits `epoch` and returns the snapshots.
async fn commit(open: &mut OpenState, epoch: u64) -> Vec<StateSnapshot> {
    let partitions = open.partitions;
    let slots: BTreeMap<_, _> =
        (open.operators.iter().map(|id| (*id, slots_of(open, *id)))).collect();
    let mut snapshots = Vec::new();
    for (id, handles) in &mut open.handles {
        for (p, handle) in handles.iter_mut().enumerate() {
            let p = u32::try_from(p).unwrap();
            for slot in &slots[id] {
                handle.put(
                    key_of(p, partitions, *slot),
                    bytes::Bytes::from(format!("v{p}@{epoch}")),
                );
            }
            snapshots.push(handle.commit_epoch(EpochId(epoch)).await.unwrap());
        }
    }
    snapshots
}

/// Every partition's row at `epoch`, one state after the other.
async fn rows(open: &OpenState, epoch: u64) -> Vec<Option<String>> {
    let mut rows = Vec::new();
    for (id, handles) in &open.handles {
        for slot in slots_of(open, *id) {
            for (p, handle) in handles.iter().enumerate() {
                let key = key_of(u32::try_from(p).unwrap(), open.partitions, slot);
                let got = handle
                    .multi_get(&[KeyRef(&key)], EpochId(epoch))
                    .await
                    .unwrap();
                rows.extend(
                    got.into_iter()
                        .map(|v| v.map(|v| String::from_utf8_lossy(&v).into_owned())),
                );
            }
        }
    }
    rows
}

fn expected(partitions: u32, epoch: u64) -> Vec<Option<String>> {
    (0..partitions)
        .map(|p| Some(format!("v{p}@{epoch}")))
        .collect()
}

/// A start on `state` that takes from `budget` and `pool`.
fn starting(
    state: &QueryState,
    plan: StatePlan,
    budget: &Arc<InstanceBudget>,
    pool: &Arc<dyn MemoryPool>,
) -> StateStart {
    StateStart::new(
        state.clone(),
        plan,
        Arc::clone(budget),
        Arc::clone(pool),
        None,
    )
}

/// A block cache outside any pool.
fn cache() -> Arc<StateCache> {
    StateCache::new(1 << 20, None)
}

#[test]
fn a_query_without_a_checkpoint_location_keeps_its_state_in_memory() {
    let state = QueryState::choose(None, true, &Config::default(), None, &cache()).unwrap();
    assert_eq!(state.names(), ["memory"]);
    assert!(state.backend().is_some());
}

#[test]
fn a_stateless_query_has_no_backend_whatever_its_location() {
    let dir = CheckpointLocation::OwnDirectory("/nonexistent/checkpoint".into());
    for location in [None, Some(&dir)] {
        let state =
            QueryState::choose(location, false, &Config::default(), None, &cache()).unwrap();
        assert!(state.names().is_empty());
        assert!(state.backend().is_none());
    }
}

/// With every store, also one the checkpoint has already, and before anything is opened.
#[test]
fn state_in_a_local_folder_that_cannot_be_protected_is_refused() {
    let dir = CheckpointLocation::Unprotected("/data/checkpoints/ticks".into());
    let found = recorded("native");
    for (config, recorded) in [
        (Config::default(), None),
        (store_config("slatedb"), None),
        (store_config("native"), None),
        (Config::default(), Some(&found)),
    ] {
        let r = QueryState::choose(Some(&dir), true, &config, recorded, &cache());
        assert_eq!(
            class(&r),
            Some(ErrorClass::KrishivStateLocalCheckpointUnsupported)
        );
        let text = message(r);
        for part in [
            "/data/checkpoints/ticks",
            "Windows",
            "object storage",
            "Linux or macOS",
        ] {
            assert!(text.contains(part), "{part}: {text}");
        }
    }
    let stateless =
        QueryState::choose(Some(&dir), false, &Config::default(), None, &cache()).unwrap();
    assert!(stateless.backend().is_none());
}

/// T6: never a silent fall-back to memory.
#[cfg(not(feature = "slatedb"))]
#[test]
fn a_checkpointed_stateful_query_is_refused_without_the_slatedb_feature() {
    let dir = CheckpointLocation::OwnDirectory(std::env::temp_dir());
    let r = QueryState::choose(Some(&dir), true, &Config::default(), None, &cache());
    assert_eq!(class(&r), Some(ErrorClass::KrishivUnsupportedFeature));
    let message = message(r);
    assert!(message.contains("`slatedb` feature"), "{message}");
}

fn recorded(store: &str) -> RecordedStore {
    RecordedStore {
        store: store.into(),
        checkpoint: "log/7.json".to_owned(),
    }
}

fn store_config(store: &str) -> Config {
    let mut config = Config::default();
    config.set("krishiv.state.store", store).unwrap();
    config
}

#[test]
fn the_checkpoint_decides_the_store_and_before_the_first_one_the_setting() {
    let unset = Config::default();
    assert_eq!(store_for(&unset, None).unwrap(), "slatedb");
    assert_eq!(store_for(&store_config("native"), None).unwrap(), "native");
    let found = recorded("native");
    assert_eq!(store_for(&unset, Some(&found)).unwrap(), "native");
    let same = store_config("native");
    assert_eq!(store_for(&same, Some(&found)).unwrap(), "native");
}

/// Refused before the location is opened: it does not exist.
#[test]
fn another_store_than_the_checkpoints_is_refused_by_name() {
    let dir = CheckpointLocation::OwnDirectory("/nonexistent/checkpoint".into());
    for (given, found) in [("native", "slatedb"), ("slatedb", "native")] {
        let r = QueryState::choose(
            Some(&dir),
            true,
            &store_config(given),
            Some(&recorded(found)),
            &cache(),
        );
        assert_eq!(class(&r), Some(ErrorClass::KrishivStateStoreMismatch));
        let message = message(r);
        for part in [given, found, "log/7.json", "new checkpoint location"] {
            assert!(message.contains(part), "{part}: {message}");
        }
    }
}

#[test]
fn a_store_this_build_lacks_is_refused_and_never_replaced() {
    let dir = CheckpointLocation::OwnDirectory("/nonexistent/checkpoint".into());
    let r = QueryState::choose(Some(&dir), true, &store_config("native"), None, &cache());
    assert_eq!(class(&r), Some(ErrorClass::KrishivUnsupportedFeature));
    let text = message(r);
    assert!(text.contains("`native`"), "{text}");

    let found = recorded("store_of_a_newer_build");
    let r = QueryState::choose(Some(&dir), true, &Config::default(), Some(&found), &cache());
    assert_eq!(class(&r), Some(ErrorClass::KrishivUnsupportedFeature));
    let text = message(r);
    assert!(text.contains("log/7.json"), "{text}");
}

#[cfg(feature = "slatedb")]
#[test]
fn a_checkpointed_stateful_query_in_a_missing_directory_is_refused() {
    let dir = CheckpointLocation::OwnDirectory("/nonexistent/checkpoint".into());
    let r = QueryState::choose(Some(&dir), true, &Config::default(), None, &cache());
    assert!(r.is_err());
}

#[tokio::test]
async fn state_in_memory_claims_no_instance_and_no_bytes() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let checks = starting(&state, plan(8), &budget, &pool);
    let started = start(&log().await.log, &config(&state), &checks)
        .await
        .unwrap();
    let open = checks.open(&started).await.unwrap();
    assert_eq!(open.handles.values().map(Vec::len).sum::<usize>(), 8);
    assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    assert_eq!(open.operators, [StateOperatorId(0)]);
    assert_eq!((open.next_operator_id, open.partitions), (1, 8));
    assert_eq!(open.partitions_kept, None);
    assert!(open.close().await.is_none());
}

#[tokio::test]
async fn a_stateless_query_opens_nothing_and_ignores_the_partition_count() {
    let state = QueryState::choose(None, false, &Config::default(), None, &cache()).unwrap();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let mut plan = stateless_plan();
    plan.partitions = 100_000;
    let checks = starting(&state, plan, &budget, &pool);
    let started = start(&log().await.log, &config(&state), &checks)
        .await
        .unwrap();
    let open = checks.open(&started).await.unwrap();
    assert!(open.handles.is_empty() && open.operators.is_empty());
}

#[tokio::test]
async fn a_partition_count_no_key_group_range_can_have_is_refused() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    for partitions in [0, 4097] {
        let checks = starting(&state, plan(partitions), &budget, &pool);
        let r = start(&log().await.log, &config(&state), &checks).await;
        assert_eq!(class(&r), Some(ErrorClass::KrishivUnsupportedFeature));
        let message = message(r);
        assert!(message.contains(&partitions.to_string()), "{message}");
    }
    let checks = starting(&state, plan(4096), &budget, &pool);
    assert!(checks.check_fresh().is_ok());
}

/// T4 on the memory backend: the checkpoint's count wins, both ways, and is reported.
#[tokio::test]
async fn a_restart_keeps_the_partition_count_of_the_checkpoint() {
    for (before, configured) in [(3, 8), (8, 3)] {
        let state = QueryState::memory();
        let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
        let log = log().await;
        let checks = starting(&state, plan(before), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut open = checks.open(&started).await.unwrap();
        let snapshots = commit(&mut open, 1).await;
        let m = manifest(1, started.generation, before, snapshots);
        append(&log, &m).await;
        drop(open.close().await);

        let checks = starting(&state, plan(configured), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let open = checks.open(&started).await.unwrap();
        assert_eq!(open.partitions, before);
        assert_eq!(
            open.partitions_kept,
            Some(PartitionsKept {
                configured,
                checkpointed: before
            })
        );
        assert_eq!(rows(&open, 1).await, expected(before, 1));
    }
}

/// F23: a restart over a topic created again is refused, though an older checkpoint exists; the
/// refusal opens no state. With `failOnDataLoss = false` it starts and warns.
#[tokio::test]
async fn a_source_with_other_data_refuses_or_warns() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let log = log().await;
    let checks = starting(&state, plan(4), &budget, &pool);
    let started = start(&log, &config(&state), &checks).await.unwrap();
    assert_eq!(checks.source_warning(&started).unwrap(), None, "fresh");
    let mut open = checks.open(&started).await.unwrap();
    // The older checkpoint is of the topic as it is now, so only a fall-back could start from it.
    for (epoch, topic_id) in [(1, 2), (2, 1)] {
        let snapshots = commit(&mut open, epoch).await;
        let mut m = manifest(epoch, started.generation, 4, snapshots);
        store_facts(&mut m, topic_id, 5);
        append(&log, &m).await;
    }
    drop(open.close().await);

    for (topic_id, may_lose, starts, warns) in [
        (2, false, false, false),
        (2, true, true, true),
        (1, false, true, false),
    ] {
        let broker = Broker {
            topic_id,
            end: 9,
            may_lose,
        };
        let plan = StatePlan {
            sources: vec![
                SourceFacts::read(Arc::new(broker), "Kafka[t]")
                    .await
                    .unwrap(),
            ],
            ..plan(4)
        };
        let checks = starting(&state, plan, &budget, &pool);
        let r = start(&log, &config(&state), &checks).await;
        if !starts {
            assert_eq!(class(&r), Some(ErrorClass::KrishivStreamSourceChanged));
            assert_eq!(budget.reserved(), 0);
            continue;
        }
        let started = r.unwrap();
        assert_eq!(started.restored.as_ref().map(|m| m.epoch), Some(EpochId(2)));
        let warning = checks.source_warning(&started).unwrap();
        assert_eq!(warning.is_some(), warns, "{warning:?}");
        if let Some(text) = warning {
            assert!(
                text.contains("epoch 2") && text.contains("Kafka[t]"),
                "{text}"
            );
        }
    }
}

/// F3: a Spark-API query whose operator changed starts with a warning under `spark` and is refused
/// under `error`; a pipeline is refused by the check itself and has no warning.
#[tokio::test]
async fn a_changed_definition_warns_or_refuses() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let log = log().await;
    let checks = starting(&state, plan(4), &budget, &pool);
    let started = start(&log, &config(&state), &checks).await.unwrap();
    assert_eq!(checks.definition_warning(&started), None, "a fresh start");
    let mut open = checks.open(&started).await.unwrap();
    let snapshots = commit(&mut open, 1).await;
    append(&log, &manifest(1, started.generation, 4, snapshots)).await;
    drop(open.close().await);

    let restart = |detail, matching, on_definition_change| StatePlan {
        operators: vec![aggregate().with_detail(detail)],
        matching,
        on_definition_change,
        ..plan(4)
    };
    let (spark, error) = (OnDefinitionChange::Spark, OnDefinitionChange::Error);
    for (plan, warns) in [
        (restart(0, Matching::Ordinal, error), false),
        (restart(0, Matching::Lineage, spark), false),
        (restart(1, Matching::Ordinal, spark), true),
    ] {
        let checks = starting(&state, plan, &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        assert!(started.restored.is_some());
        let warning = checks.definition_warning(&started);
        assert_eq!(warning.is_some(), warns, "{warning:?}");
        if let Some(text) = warning {
            assert!(text.contains("its functions or output changed"), "{text}");
            assert!(
                text.contains("krishiv.stream.restore.onDefinitionChange"),
                "{text}"
            );
        }
    }
    for plan in [
        restart(1, Matching::Ordinal, error),
        restart(1, Matching::Lineage, spark),
    ] {
        let checks = starting(&state, plan, &budget, &pool);
        let r = start(&log, &config(&state), &checks).await;
        assert_eq!(
            class(&r),
            Some(ErrorClass::StreamingStatefulOperatorNotMatchInStateMetadata)
        );
    }
}

/// A start that restores nothing still refuses names its checkpoints could not hold.
#[test]
fn a_fresh_start_checks_the_names() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let twice = StatePlan {
        operators: vec![aggregate().with_name("a"), aggregate().with_name("a")],
        ..plan(4)
    };
    let r = starting(&state, twice, &budget, &pool).check_fresh();
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
}

/// A checkpoint without stateful operators has no partition count to keep.
#[tokio::test]
async fn a_first_stateful_operator_uses_the_configured_partition_count() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let log = log().await;
    append(&log, &manifest(1, 0, 0, Vec::new())).await;
    let checks = starting(&state, plan(5), &budget, &pool);
    let started = start(&log, &config(&state), &checks).await.unwrap();
    assert!(started.restored.is_some());
    let open = checks.open(&started).await.unwrap();
    assert_eq!((open.partitions, open.partitions_kept), (5, None));
    assert_eq!(rows(&open, 1).await, vec![None; 5]);
}

/// The first start of a query: its operators get ids, and nothing is restored.
#[tokio::test]
async fn a_first_start_assigns_ids_and_no_snapshots() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let log = log().await;
    let checks = starting(&state, plan(3), &budget, &pool);
    let started = start(&log, &config(&state), &checks).await.unwrap();
    let assigned = checks.assign(&started).unwrap();
    assert_eq!(assigned.operators.len(), 1);
    assert_eq!(assigned.operators[0].id.0, 0);
    assert!(assigned.operators[0].restore.is_none());
    assert_eq!(assigned.next_operator_id, 1);
    let default = OperatorDescriptor::DEFAULT_STATE;
    assert_eq!(assigned.operators[0].new_states, [default]);
    assert_eq!(
        assigned.operators[0].layout.place(default).unwrap(),
        place(0)
    );
    assert_eq!(assigned.next_state_slot, 1);
    assert_eq!((assigned.partitions, assigned.partitions_kept), (3, None));
    assert!(assigned.backend.is_some());
    // State in memory has no instances to claim.
    assert!(assigned.claim.is_none());
}

/// A restart gives each operator its snapshots and keeps the checkpoint's partition count.
#[tokio::test]
async fn a_restart_assigns_the_checkpoints_snapshots_and_partitions() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let log = log().await;
    let checks = starting(&state, plan(2), &budget, &pool);
    let started = start(&log, &config(&state), &checks).await.unwrap();
    let mut open = checks.open(&started).await.unwrap();
    let snapshots = commit(&mut open, 1).await;
    append(&log, &manifest(1, started.generation, 2, snapshots.clone())).await;
    drop(open.close().await);

    let checks = starting(&state, plan(5), &budget, &pool);
    let started = start(&log, &config(&state), &checks).await.unwrap();
    let assigned = checks.assign(&started).unwrap();
    let operator = &assigned.operators[0];
    let restore = operator.restore.as_ref().unwrap();
    assert_eq!(
        (restore.epoch, &restore.snapshots),
        (EpochId(1), &snapshots)
    );
    assert!(operator.new_states.is_empty());
    let state = OperatorDescriptor::DEFAULT_STATE;
    assert_eq!(operator.layout.place(state).unwrap(), place(0));
    assert_eq!(assigned.next_state_slot, 1);
    assert_eq!(assigned.next_operator_id, 1);
    let kept = PartitionsKept {
        configured: 5,
        checkpointed: 2,
    };
    assert_eq!(
        (assigned.partitions, assigned.partitions_kept),
        (2, Some(kept))
    );
}

#[test]
fn a_manifest_without_a_partitions_snapshot_is_refused_by_name() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let checks = starting(&state, plan(4), &budget, &pool);
    assert!(checks.check_plan(&manifest(3, 0, 4, made_up(4))).is_ok());
    let mut short = made_up(4);
    let gone = short.remove(2).groups;
    let r = checks.check_plan(&manifest(3, 0, 4, short));
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
    let message = message(r);
    let groups = format!("key groups {}..{}", gone.start, gone.end);
    assert!(
        message.contains("has no state snapshot of operator 0") && message.contains(&groups),
        "{message}"
    );
    // The ranges of another count do not stand in for the missing ones.
    let r = checks.check_plan(&manifest(3, 0, 4, made_up(2)));
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
}

/// Codex on #1631: the plan check takes a state the stored operator has not as new, so it gets a new
/// slot in the operator's snapshots; those must all be there.
#[test]
fn a_state_added_to_a_stored_operator_gets_a_new_slot_in_its_snapshots() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let checks = starting(&state, plan_with_added_state(4), &budget, &pool);
    let m = manifest(3, 0, 4, made_up(4));
    checks.check_plan(&m).unwrap();
    let ids = [(StateOperatorId(0), true)];
    let openings = checks.openings(&ids, 4, Some(&m)).unwrap();
    assert_eq!(openings.len(), 4);
    assert!(openings.iter().all(|o| o.from.is_some()));
    let (layouts, next) = checks
        .layouts(&[Some(StateOperatorId(0))], Some(&m))
        .unwrap();
    assert_eq!(layouts[0].states["added"], place(1));
    assert_eq!(
        layouts[0].states[OperatorDescriptor::DEFAULT_STATE],
        place(0)
    );
    assert_eq!(next, 2);
    let mut short = made_up(4);
    short.remove(2);
    let message = message(checks.check_plan(&manifest(3, 0, 4, short)));
    assert!(
        message.contains("has no state snapshot of operator 0"),
        "{message}"
    );
}

/// The key of a deduplication becomes collated, or stops being it: the start is refused before a state is
/// opened, also with the schema check off; it does not go on with every key forgotten.
#[test]
fn a_state_under_another_key_format_is_refused() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(4), pool(MIB));
    let named = |collated: bool, schema_check: bool| {
        let mut plan = plan(4);
        plan.schema_check = schema_check;
        let states = &mut plan.operators[0].states;
        let schemas = states.remove(OperatorDescriptor::DEFAULT_STATE).unwrap();
        states.insert(state_name("dedup_keys", collated), schemas);
        plan
    };
    for (was, is) in [(false, true), (true, false)] {
        let mut m = manifest(3, 0, 4, made_up(4));
        let stored = m.operators.get_mut(&StateOperatorId(0)).unwrap();
        stored.descriptor = named(was, true).operators.remove(0);
        stored.places = [(state_name("dedup_keys", was), place(0))].into();
        for schema_check in [true, false] {
            let same = starting(&state, named(was, schema_check), &budget, &pool);
            same.check_plan(&m).unwrap();
            let changed = starting(&state, named(is, schema_check), &budget, &pool);
            assert_eq!(
                class(&changed.check_plan(&m)),
                Some(ErrorClass::StateStoreKeySchemaNotCompatible)
            );
        }
    }
}

/// A query that has used every slot starts again, but takes no further state; nothing is opened.
#[test]
fn a_state_past_the_last_slot_is_refused_by_the_checks() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let mut m = manifest(3, 0, 4, made_up(4));
    m.next_state_slot = crate::state_layout::STATE_SLOTS;
    let same = starting(&state, plan(4), &budget, &pool);
    assert!(same.check_plan(&m).is_ok());
    let more = starting(&state, plan_with_added_state(4), &budget, &pool);
    let r = more.check_plan(&m);
    assert_eq!(class(&r), Some(ErrorClass::KrishivStateSlotsExhausted));
}

/// A state the plan drops loses its rows, also when the first start without it ended before its
/// first commit; added again, it is empty at a slot no state has had.
#[tokio::test]
async fn a_dropped_state_is_deleted_and_comes_back_empty() {
    let state = QueryState::memory();
    let (budget, pool) = (InstanceBudget::new(1), pool(MIB));
    let log = log().await;
    let checks = starting(&state, plan_with_added_state(4), &budget, &pool);
    let started = start(&log, &config(&state), &checks).await.unwrap();
    let mut open = checks.open(&started).await.unwrap();
    let slot = open.layouts[0].states["added"].slot;
    let mut m = manifest(1, started.generation, 4, commit(&mut open, 1).await);
    let places = &mut m.operators.get_mut(&StateOperatorId(0)).unwrap().places;
    *places = open.layouts[0].states.clone();
    m.next_state_slot = open.next_state_slot;
    let stored = &mut m.operators.get_mut(&StateOperatorId(0)).unwrap().descriptor;
    *stored = plan_with_added_state(4).operators.remove(0);
    append(&log, &m).await;
    drop(open.close().await);

    // Twice: the first of these starts ends before it commits.
    for commits in [false, true] {
        let checks = starting(&state, plan(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut open = checks.open(&started).await.unwrap();
        assert_eq!(open.layouts[0].retired, [slot]);
        if commits {
            let snapshots = commit(&mut open, 2).await;
            for (p, handle) in open.handles[&StateOperatorId(0)].iter().enumerate() {
                let key = key_of(u32::try_from(p).unwrap(), 4, slot);
                let got = handle.multi_get(&[KeyRef(&key)], EpochId(2)).await.unwrap();
                assert_eq!(got, [None]);
            }
            let mut m = manifest(2, started.generation, 4, snapshots);
            let stored = m.operators.get_mut(&StateOperatorId(0)).unwrap();
            stored.places = open.layouts[0].states.clone();
            m.next_state_slot = open.next_state_slot;
            append(&log, &m).await;
        }
        drop(open.close().await);
    }

    let checks = starting(&state, plan_with_added_state(4), &budget, &pool);
    let started = start(&log, &config(&state), &checks).await.unwrap();
    let open = checks.open(&started).await.unwrap();
    assert_eq!(open.layouts[0].states["added"].slot, StateSlot(2));
    assert_eq!(
        rows(&open, 2).await,
        [vec![None; 4], expected(4, 2)].concat()
    );
}

#[cfg(all(feature = "slatedb", feature = "test-store"))]
mod restart;

#[cfg(all(feature = "slatedb", feature = "test-store"))]
mod reopen;

/// Durable state, over an in-memory object store.
#[cfg(all(feature = "slatedb", feature = "test-store"))]
mod durable {
    use futures::TryStreamExt as _;

    use super::*;

    /// What one instance claims here.
    pub(super) const PER_INSTANCE: usize = 8 * MIB;

    pub(super) fn durable() -> (Arc<InMemory>, QueryState) {
        let store = Arc::new(InMemory::new());
        let backend = SlateDbBackend::new(
            StateStore::for_tests(Arc::clone(&store) as _),
            Path::from("q"),
            &SlateDbOptions {
                block_cache_bytes: 1 << 20,
                max_unflushed_bytes: PER_INSTANCE as u64,
                ..SlateDbOptions::default()
            },
        );
        (store, QueryState::slatedb(backend))
    }

    async fn state_files(store: &InMemory) -> usize {
        store
            .list(Some(&Path::from("q/state")))
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len()
    }

    /// T9 (b): one instance short.
    #[tokio::test]
    async fn a_start_over_the_instance_limit_is_refused_with_nothing_opened() {
        let (store, state) = durable();
        let (budget, pool) = (InstanceBudget::new(3), pool(1024 * MIB));
        let checks = starting(&state, plan(4), &budget, &pool);
        let r = start(&log().await.log, &config(&state), &checks).await;
        assert_eq!(class(&r), Some(ErrorClass::KrishivStateInstanceLimit));
        drop(checks);
        assert_eq!(state_files(&store).await, 0);
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    #[tokio::test]
    async fn a_start_the_memory_pool_cannot_hold_is_refused_and_gives_everything_back() {
        let (store, state) = durable();
        let (budget, pool) = (InstanceBudget::new(16), pool(3 * PER_INSTANCE));
        let checks = starting(&state, plan(4), &budget, &pool);
        let r = start(&log().await.log, &config(&state), &checks).await;
        assert_eq!(class(&r), Some(ErrorClass::UnableToAcquireMemory));
        drop(checks);
        assert_eq!(state_files(&store).await, 0);
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    /// Two queries of one engine: each claims its write buffers, both together one cache.
    #[tokio::test]
    async fn queries_that_share_a_cache_reserve_it_once() {
        let (budget, pool) = (InstanceBudget::new(8), pool(1024 * MIB));
        let cache = StateCache::new(64 * MIB as u64, Some(Arc::clone(&pool)));
        let state = || {
            let backend = durable().1.slate().unwrap().clone();
            QueryState::slatedb(backend.with_cache(Arc::clone(&cache)))
        };
        let (first, second) = (state(), state());
        let m = manifest(1, 0, 4, made_up(4));
        let one = starting(&first, plan(4), &budget, &pool);
        one.check_plan(&m).unwrap();
        assert_eq!(pool.reserved(), 64 * MIB + 4 * PER_INSTANCE);
        let two = starting(&second, plan(4), &budget, &pool);
        two.check_plan(&m).unwrap();
        assert_eq!(pool.reserved(), 64 * MIB + 8 * PER_INSTANCE);
        drop(one);
        assert_eq!(pool.reserved(), 64 * MIB + 4 * PER_INSTANCE);
        drop(two);
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    /// The write buffers fit, the cache does not: nothing stays claimed.
    #[tokio::test]
    async fn a_start_whose_cache_the_pool_cannot_hold_is_refused() {
        let (budget, pool) = (InstanceBudget::new(8), pool(5 * PER_INSTANCE));
        let cache = StateCache::new(64 * MIB as u64, Some(Arc::clone(&pool)));
        let backend = durable().1.slate().unwrap().clone();
        let state = QueryState::slatedb(backend.with_cache(cache));
        let checks = starting(&state, plan(4), &budget, &pool);
        let r = start(&log().await.log, &config(&state), &checks).await;
        assert_eq!(class(&r), Some(ErrorClass::UnableToAcquireMemory));
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    /// Commit, close, restore; the claim is held in between and given back at the end.
    #[tokio::test]
    async fn a_restart_reads_the_committed_rows_and_an_in_run_retry_keeps_its_claim() {
        let (_, state) = durable();
        let (budget, pool) = (InstanceBudget::new(4), pool(1024 * MIB));
        let log = log().await;
        let checks = starting(&state, plan(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut open = checks.open(&started).await.unwrap();
        assert_eq!(budget.reserved(), 4);
        assert!(pool.reserved() >= 4 * PER_INSTANCE);
        let snapshots = commit(&mut open, 1).await;
        let m = manifest(1, started.generation, 4, snapshots);
        append(&log, &m).await;
        // A second epoch no manifest names: the restore must not see it.
        commit(&mut open, 2).await;

        let claim = open.close().await;
        assert!(claim.is_some());
        assert_eq!(budget.reserved(), 4);
        let checks = StateStart::new(
            state.clone(),
            plan(4),
            Arc::clone(&budget),
            Arc::clone(&pool),
            claim,
        );
        let started = start(&log, &config(&state), &checks).await.unwrap();
        assert_eq!(started.generation, 1);
        let open = checks.open(&started).await.unwrap();
        assert_eq!(rows(&open, 1).await, expected(4, 1));
        assert_eq!(budget.reserved(), 4);
        drop(open.close().await);
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    /// The checkpoint's parent directory is moved away and a link to another directory put in its place while
    /// the query runs: the state goes on in the directory that was opened, and nothing lands behind the link.
    #[cfg(unix)]
    #[tokio::test]
    async fn anchored_state_does_not_follow_a_directory_that_becomes_a_link() {
        let tmp = tempfile::tempdir().unwrap();
        let top = tmp.path().canonicalize().unwrap();
        let (parent, moved, outside) = (top.join("a"), top.join("moved"), top.join("outside"));
        std::fs::create_dir(&parent).unwrap();
        std::fs::create_dir(&outside).unwrap();
        let target = parent.join("q");
        let names: Vec<String> = target
            .components()
            .filter_map(|c| match c {
                std::path::Component::Normal(name) => Some(name.to_str().unwrap().to_owned()),
                _ => None,
            })
            .collect();
        let location = CheckpointLocation::Anchored {
            store: krishiv_io::BeneathStore::anchor(&target).unwrap(),
            root: krishiv_io::local_object_path(&names).unwrap(),
        };
        let choose = || {
            QueryState::choose(Some(&location), true, &Config::default(), None, &cache()).unwrap()
        };
        let state = choose();
        let (budget, pool) = (InstanceBudget::new(4), pool(1024 * MIB));
        let log = log().await;
        let checks = starting(&state, plan(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut open = checks.open(&started).await.unwrap();

        std::fs::rename(&parent, &moved).unwrap();
        std::os::unix::fs::symlink(&outside, &parent).unwrap();
        let snapshots = commit(&mut open, 1).await;
        append(&log, &manifest(1, started.generation, 4, snapshots)).await;
        drop(open.close().await);

        let state = choose();
        let checks = starting(&state, plan(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let open = checks.open(&started).await.unwrap();
        assert_eq!(rows(&open, 1).await, expected(4, 1));
        drop(open.close().await);
        assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
        assert!(moved.join("q/state").is_dir());
    }

    /// The claim moves into the assignment, and one given back serves the next assignment.
    #[tokio::test]
    async fn an_assignment_holds_the_claim_until_it_is_given_back() {
        let (store, state) = durable();
        let (budget, pool) = (InstanceBudget::new(4), pool(1024 * MIB));
        let log = log().await;
        let checks = starting(&state, plan(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut assigned = checks.assign(&started).unwrap();
        assert_eq!(state_files(&store).await, 0);
        assert_eq!(budget.reserved(), 4);
        assert!(pool.reserved() >= 4 * PER_INSTANCE);
        checks.give_back(assigned.claim.take());
        assert_eq!(budget.reserved(), 4);
        // The budget has room for one claim only, so this is the same one.
        let assigned = checks.assign(&started).unwrap();
        assert!(assigned.claim.is_some());
        drop(checks);
        assert_eq!(budget.reserved(), 4);
        drop(assigned.claim);
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    /// A restart whose operator has a further state: the stored one keeps its rows, the new one is
    /// empty and takes writes.
    #[tokio::test]
    async fn a_restart_with_an_added_state_opens_it_empty() {
        let (_, state) = durable();
        let (budget, pool) = (InstanceBudget::new(4), pool(1024 * MIB));
        let log = log().await;
        let checks = starting(&state, plan(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut open = checks.open(&started).await.unwrap();
        let snapshots = commit(&mut open, 1).await;
        append(&log, &manifest(1, started.generation, 4, snapshots)).await;
        drop(open.close().await);

        let checks = starting(&state, plan_with_added_state(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut open = checks.open(&started).await.unwrap();
        // The states are in name order: `added`, then `default`.
        let empty = vec![None; 4];
        assert_eq!(rows(&open, 1).await, [empty, expected(4, 1)].concat());
        assert_eq!(commit(&mut open, 2).await.len(), 4);
        assert_eq!(
            rows(&open, 2).await,
            [expected(4, 2), expected(4, 2)].concat()
        );
        drop(open.close().await);
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    /// The claim outlives the failed open, so no other query can take its place before the retry.
    #[tokio::test]
    async fn an_open_that_fails_keeps_its_claim_for_the_retry() {
        let (_, state) = durable();
        let (budget, pool) = (InstanceBudget::new(4), pool(1024 * MIB));
        let checks = starting(&state, plan(4), &budget, &pool);
        let mut started = start(&log().await.log, &config(&state), &checks)
            .await
            .unwrap();
        // The backend refuses these: they are another backend's.
        started.restored = Some(manifest(1, 0, 4, made_up(4)));
        assert!(checks.open(&started).await.is_err());
        assert_eq!(budget.reserved(), 4);
        assert!(pool.reserved() >= 4 * PER_INSTANCE);
        assert!(budget.reserve(1).is_err());

        started.restored = None;
        let open = checks.open(&started).await.unwrap();
        assert_eq!(budget.reserved(), 4);
        drop(open.close().await);
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    /// T9 (c): the checkpoint stays as it was and starts again once the limit is raised.
    #[tokio::test]
    async fn a_restart_under_a_lowered_limit_is_refused_and_works_once_it_is_raised() {
        let (store, state) = durable();
        let pool = pool(1024 * MIB);
        let log = log().await;
        let budget = InstanceBudget::new(4);
        let checks = starting(&state, plan(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut open = checks.open(&started).await.unwrap();
        let snapshots = commit(&mut open, 1).await;
        let m = manifest(1, started.generation, 4, snapshots);
        append(&log, &m).await;
        drop(open.close().await);
        let files = state_files(&store).await;

        let low = InstanceBudget::new(3);
        // The configured count would fit; the checkpoint's does not.
        let checks = starting(&state, plan(2), &low, &pool);
        let r = start(&log, &config(&state), &checks).await;
        assert_eq!(class(&r), Some(ErrorClass::KrishivStateInstanceLimit));
        drop(checks);
        assert_eq!(low.reserved(), 0);
        assert_eq!(state_files(&store).await, files);

        let checks = starting(&state, plan(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let open = checks.open(&started).await.unwrap();
        assert_eq!(rows(&open, 1).await, expected(4, 1));
        drop(open.close().await);
    }

    /// A fall-back to a checkpoint of another size never holds two claims.
    #[tokio::test]
    async fn a_claim_of_another_size_replaces_the_first() {
        let (_, state) = durable();
        let (budget, pool) = (InstanceBudget::new(4), pool(1024 * MIB));
        let checks = starting(&state, plan(4), &budget, &pool);
        for (partitions, held) in [(4, 4), (3, 3), (3, 3), (4, 4)] {
            let m = manifest(1, 0, partitions, made_up(partitions));
            checks.check_plan(&m).unwrap();
            assert_eq!(budget.reserved(), held);
        }
        drop(checks);
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    /// Files of a newer build: the start is refused before it writes, so the run that can read them goes on. A
    /// damaged file is not a newer one.
    #[tokio::test]
    async fn state_files_of_a_newer_build_refuse_the_start_before_it_writes() {
        let (store, state) = durable();
        let (budget, pool) = (InstanceBudget::new(4), pool(1024 * MIB));
        let log = log().await;
        let checks = starting(&state, plan(4), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut open = checks.open(&started).await.unwrap();
        let snapshots = commit(&mut open, 1).await;
        let m = manifest(1, started.generation, 4, snapshots);
        append(&log, &m).await;
        drop(open.close().await);
        let slots = log.slots(None).await.unwrap();

        let files: Vec<_> = store.list(None).try_collect().await.unwrap();
        let file = (files.into_iter().map(|f| f.location))
            .find(|f| f.extension() == Some("sst"))
            .unwrap();
        let whole = store.get(&file).await.unwrap().bytes().await.unwrap();
        let end = whole.len() - 2;
        let newer = [&whole[..end], &3_u16.to_be_bytes()].concat();
        store.put(&file, newer.into()).await.unwrap();

        let checks = starting(&state, plan(4), &budget, &pool);
        let r = start(&log, &config(&state), &checks).await;
        assert_eq!(
            class(&r),
            Some(ErrorClass::CannotLoadStateStoreUnexpectedVersion)
        );
        assert_eq!(log.slots(None).await.unwrap(), slots);

        store
            .put(&file, whole.slice(..end / 2).into())
            .await
            .unwrap();
        assert!(checks.check_formats(&m).await.is_ok());
    }

    /// The claim is taken, then a later check of the start refuses it.
    #[tokio::test]
    async fn a_start_refused_after_the_claim_leaves_the_counts_unchanged() {
        let (_, state) = durable();
        let (budget, pool) = (InstanceBudget::new(8), pool(1024 * MIB));
        let log = log().await;
        // `verify` cannot read these: their handles are no SlateDB handles.
        let snapshots = made_up(4)
            .into_iter()
            .map(|s| {
                StateSnapshot::new(
                    s.namespace,
                    s.groups,
                    s.epoch,
                    krishiv_state::SLATEDB_BACKEND,
                    1,
                    b"h",
                )
            })
            .collect();
        append(&log, &manifest(1, 0, 4, snapshots)).await;
        let checks = starting(&state, plan(4), &budget, &pool);
        let r = start(&log, &config(&state), &checks).await;
        assert!(r.is_err());
        drop(checks);
        assert_eq!((budget.reserved(), pool.reserved()), (0, 0));
    }

    /// The state of a local checkpoint is written below the open directory: a link put in the path later is refused,
    /// and nothing reaches its target.
    #[cfg(unix)]
    #[tokio::test]
    async fn local_state_stays_in_the_directory_that_was_opened() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let (at, target) = (base.join("query"), base.join("target"));
        std::fs::create_dir(&at).unwrap();
        std::fs::create_dir(&target).unwrap();
        let names: Vec<_> = at.iter().skip(1).map(|n| n.to_str().unwrap()).collect();
        let place = CheckpointLocation::Anchored {
            store: krishiv_io::BeneathStore::anchor(&at).unwrap(),
            root: krishiv_io::local_object_path(&names).unwrap(),
        };
        let state = QueryState::choose(
            Some(&place),
            true,
            &Config::default(),
            None,
            &StateCache::new(1 << 20, None),
        )
        .unwrap();
        let (budget, pool) = (InstanceBudget::new(4), pool(4096 * MIB));
        let log = log().await;
        let checks = starting(&state, plan(2), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let mut open = checks.open(&started).await.unwrap();
        let snapshots = commit(&mut open, 1).await;
        append(&log, &manifest(1, started.generation, 2, snapshots)).await;
        drop(open.close().await);

        let checks = starting(&state, plan(2), &budget, &pool);
        let started = start(&log, &config(&state), &checks).await.unwrap();
        let open = checks.open(&started).await.unwrap();
        assert_eq!(rows(&open, 1).await, expected(2, 1));
        drop(open.close().await);

        std::fs::rename(&at, base.join("moved")).unwrap();
        std::os::unix::fs::symlink(&target, &at).unwrap();
        let checks = starting(&state, plan(2), &budget, &pool);
        let restart = async {
            match start(&log, &config(&state), &checks).await {
                Ok(started) => checks.open(&started).await.err(),
                Err(e) => Some(e),
            }
        };
        let refused = tokio::time::timeout(std::time::Duration::from_secs(60), restart)
            .await
            .expect("a refused directory ends the start");
        let refused = refused.expect("the link is refused");
        let causes =
            std::iter::successors(Some(&refused as &dyn std::error::Error), |e| e.source());
        let causes: Vec<_> = causes.map(ToString::to_string).collect();
        assert!(
            causes.iter().any(|c| c.contains("symbolic link")),
            "{causes:?}"
        );
        assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
    }
}
