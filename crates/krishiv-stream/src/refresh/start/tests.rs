// SPDX-License-Identifier: Apache-2.0
//! A refresh that goes on from a checkpoint of another plan of the same view, and the checkpoints it refuses because
//! an operator would start empty.

use krishiv_exec::aggregate::AggregateExpr;
use krishiv_exec::planner::MemoryTables;
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_plan::{ReadSource, TableVersion};
use krishiv_state::{InstanceBudget, VerifyDepth};
use krishiv_types::stream::{EpochId, SourceId};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};

use super::*;
use crate::WriterId;
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;
use crate::delta_scan::tests::MemoryChanges;
use crate::manifest::Manifest;
use crate::manifest::tests::sample;
use crate::plan_check::{LINEAGE_VERSION, StoredOperator};
use crate::recovery::{QueryState, StartConfig, StateStart, WriterClaim, start};
use crate::refresh::lower::SourceRange;
use crate::refresh::lower::tests::{
    GROUPS, Restore, aggregate, apply, distinct, joined, lower, physical, range, rows, run, scan,
    total, union,
};

const PARTITIONS: u32 = 2;

fn tables() -> [Arc<MemoryChanges>; 2] {
    let table = || {
        Arc::new(MemoryChanges::new(&[
            &[(1, 1), (2, 2), (3, 1)],
            &[(2, -1), (4, 1)],
        ]))
    };
    [table(), table()]
}

/// The assignment of `root` from a checkpoint with the state `stored`, or from none.
async fn assigned(
    state: &QueryState,
    root: PhysNode,
    stored: Option<&(StateAssignment, Restore)>,
) -> Result<StateAssignment> {
    let backend = state.backend().unwrap();
    let lowered = lower(root, &tables(), (None, 0), &backend, &Restore::new())?;
    let plan = state_plan(QueryId(7), &lowered, PARTITIONS, Vec::new());
    let checks = StateStart::new(
        state.clone(),
        plan,
        InstanceBudget::new(64),
        TreePool::new(&MemoryConfig {
            limit: Some(1 << 20),
            ..MemoryConfig::default()
        }),
        None,
    );
    let store = Arc::new(InMemory::new());
    let metadata = PutPayload::from_static(b"{}");
    store
        .put(&Path::from("q/metadata"), metadata)
        .await
        .unwrap();
    let root = CheckpointRoot::new(store as _, Path::from("q"));
    let config = StartConfig {
        on_corrupt_checkpoint: crate::generation::OnCorruptCheckpoint::Fail,
        verify_state: VerifyDepth::Structure,
        max_failed_starts: 100,
        max_ancestors: 64,
        destructive_hold_back: false,
        state_format_version: 1,
        state_backends: state.names(),
        key_group_hash: 1,
        key_groups: 4096,
        plan_features: krishiv_plan_codec::ReaderFeatures::all(),
        sources: PlanSources::Unnamed(1),
        started_at_ms: 1_765_000_000_000,
        claim: WriterClaim::default(),
    };
    let log = CheckpointLog::new(root, WriterId([9; 16]));
    let mut started = start(&log, &config, &checks).await?;
    started.restored = stored.map(|(assignment, state)| manifest(assignment, state));
    checks.assign(&started)
}

/// The checkpoint a refresh with `assignment` writes after its operators committed `state`.
fn manifest(assignment: &StateAssignment, state: &Restore) -> Manifest {
    let mut manifest = sample();
    manifest.query_id = QueryId(7);
    manifest.key_group_ranges = assignment.partitions;
    manifest.next_operator_id = assignment.next_operator_id;
    manifest.next_state_slot = assignment.next_state_slot;
    // `first` runs as epoch 0.
    manifest.epoch = EpochId(0);
    manifest.operators = (0..)
        .zip(&assignment.operators)
        .map(|(ordinal, op)| {
            let stored = StoredOperator {
                ordinal,
                lineage_version: LINEAGE_VERSION,
                descriptor: op.descriptor.clone(),
                places: op.layout.states.clone(),
                ttl: None,
            };
            (op.id, stored)
        })
        .collect();
    manifest.state = (state.iter())
        .map(|(id, snapshots)| (StateOperatorId(id.0), snapshots.clone()))
        .collect();
    manifest
}

fn assigned_lower(
    root: PhysNode,
    assignment: &StateAssignment,
    restored: bool,
    ranges: [(Option<i64>, i64); 2],
) -> Result<LoweredRefresh> {
    let worker = WorkerContext::new(Arc::new(MemoryTables::new()));
    let tables = tables();
    let mut sources = (0..).zip(tables.iter().zip(ranges));
    let eval = (StreamAggregateEval::default(), LateRetraction::Error);
    lower_assigned(&physical(root), &worker, eval, assignment, restored, |_| {
        let (id, (table, (from, to))) = sources.next().expect("a table for each scan");
        Ok(ChangeBinding {
            id: SourceId(id),
            source: Arc::clone(table) as _,
            range: SourceRange {
                from: from.map(TableVersion),
                to: TableVersion(to),
            },
        })
    })
}

const WHOLE: [(Option<i64>, i64); 2] = [(None, 0); 2];
const CHANGES: [(Option<i64>, i64); 2] = [(Some(0), 1); 2];

/// The first refresh of `root`: its rows, and what its checkpoint is made of.
async fn first(
    state: &QueryState,
    root: fn() -> PhysNode,
) -> (
    crate::refresh::lower::tests::Rows,
    (StateAssignment, Restore),
) {
    let assignment = assigned(state, root(), None).await.unwrap();
    let lowered = assigned_lower(root(), &assignment, false, WHOLE).unwrap();
    let (view, kept) = run(&lowered, 0, PARTITIONS).await;
    (view, (assignment, kept))
}

/// [`joined`] as another planner run numbers its operators.
fn renumbered() -> PhysNode {
    let ids = [StateOperatorId(31), StateOperatorId(30)];
    let plan = with_state_ids(&physical(joined()), &ids).unwrap();
    plan.root().clone()
}

#[tokio::test]
async fn a_refresh_goes_on_from_the_state_of_the_one_before() {
    let state = QueryState::memory();
    let (mut view, checkpoint) = first(&state, joined).await;

    let next = assigned(&state, renumbered(), Some(&checkpoint))
        .await
        .unwrap();
    let ids = |assignment: &StateAssignment| -> Vec<u32> {
        assignment.operators.iter().map(|op| op.id.0).collect()
    };
    assert_eq!(ids(&next), ids(&checkpoint.0), "the checkpoint's ids");
    let lowered = assigned_lower(renumbered(), &next, true, CHANGES).unwrap();
    apply(&mut view, run(&lowered, 1, PARTITIONS).await.0);
    let expected = rows(&[([1, 1], 1), ([2, 1], 1), ([3, 1], 1), ([4, 1], 1)]);
    assert_eq!(view, expected);
}

#[tokio::test]
async fn changes_without_the_state_of_the_rows_before_them_are_refused() {
    let state = QueryState::memory();
    let empty = assigned(&state, joined(), None).await.unwrap();
    // One table read from a version is enough: the join has its other rows only in its state.
    for ranges in [CHANGES, [(None, 1), (Some(0), 1)]] {
        let error = assigned_lower(joined(), &empty, false, ranges).unwrap_err();
        assert!(state_does_not_fit(&error), "{error}");
    }
    assert!(assigned_lower(joined(), &empty, false, WHOLE).is_ok());

    // A checkpoint that lost one snapshot: `StateStart` refuses it before, this check does not rely on that.
    let (_, checkpoint) = first(&state, joined).await;
    let mut next = assigned(&state, joined(), Some(&checkpoint)).await.unwrap();
    assert!(assigned_lower(joined(), &next, true, CHANGES).is_ok());
    let restore = next.operators[1].restore.as_mut().unwrap();
    restore.snapshots.pop();
    let error = assigned_lower(joined(), &next, true, CHANGES).unwrap_err();
    assert!(state_does_not_fit(&error), "{error}");

    // One that has the operator without one of its states, which would start empty.
    let mut next = assigned(&state, joined(), Some(&checkpoint)).await.unwrap();
    let name = next.operators[1].layout.states.keys().next().unwrap();
    next.operators[1].new_states = vec![name.clone()];
    let error = assigned_lower(joined(), &next, true, CHANGES).unwrap_err();
    assert!(state_does_not_fit(&error), "{error}");
}

/// A stream would start the aggregate empty and go on.
#[tokio::test]
async fn an_operator_the_checkpoint_does_not_have_is_refused() {
    let state = QueryState::memory();
    let (_, checkpoint) = first(&state, || distinct(scan())).await;
    let grown = || total(distinct(scan()));
    let next = assigned(&state, grown(), Some(&checkpoint)).await.unwrap();
    // Also when a caller says it reads whole tables: a checkpoint's offsets win over that.
    for ranges in [CHANGES, WHOLE] {
        let error = assigned_lower(grown(), &next, true, ranges).unwrap_err();
        assert!(state_does_not_fit(&error), "{error}");
    }
}

/// A build with another `KEY_FORMAT` or `COLLATION_DATA` asks for states of other names (`rows::norm_key::state_name`),
/// so the root of the older build does not fit and nothing in it is read.
#[tokio::test]
async fn state_with_other_key_formats_is_refused() {
    let state = QueryState::memory();
    for other in [".k0", ".k1.c0"] {
        let (_, mut checkpoint) = first(&state, joined).await;
        assert!(assigned(&state, joined(), Some(&checkpoint)).await.is_ok());
        let (assignment, _) = &mut checkpoint;
        let renamed = |name: &str| {
            assert!(name.ends_with(".k1"), "{name}");
            name.replace(".k1", other)
        };
        for op in &mut assignment.operators {
            let states = std::mem::take(&mut op.descriptor.states);
            op.descriptor.states = (states.into_iter())
                .map(|(name, schemas)| (renamed(&name), schemas))
                .collect();
        }
        let next = assigned(&state, joined(), Some(&checkpoint)).await.unwrap();
        let error = assigned_lower(joined(), &next, true, CHANGES).unwrap_err();
        assert!(state_does_not_fit(&error), "{other}: {error}");
    }
}

#[tokio::test]
async fn an_operator_that_computes_something_else_is_refused() {
    let state = QueryState::memory();
    let (_, checkpoint) = first(&state, joined).await;
    let PhysNode::StreamIncAggregate(plan) = joined() else {
        panic!("an aggregate");
    };
    let calls = vec![AggregateExpr::new(
        krishiv_exec::aggregate::AggregateFunction::Count,
        0,
        arrow_schema::DataType::Int64,
        "c",
    )];
    let changed = aggregate(GROUPS, *plan.input, vec![0], calls);
    let error = assigned(&state, changed, Some(&checkpoint))
        .await
        .unwrap_err();
    assert!(state_does_not_fit(&error), "{error}");
    let error = assigned(&state, distinct(scan()), Some(&checkpoint)).await;
    assert!(state_does_not_fit(&error.unwrap_err()));
}

#[tokio::test]
async fn a_plan_without_state_needs_none() {
    let state = QueryState::memory();
    let assignment = assigned(&state, scan(), None).await.unwrap();
    assert!(assignment.operators.is_empty());
    for (restored, ranges) in [(false, WHOLE), (false, CHANGES), (true, CHANGES)] {
        assert!(assigned_lower(scan(), &assignment, restored, ranges).is_ok());
    }
    assert!(assigned_lower(scan(), &StateAssignment::stateless(), true, CHANGES).is_ok());
}

#[tokio::test]
async fn the_state_of_another_plan_is_an_internal_error() {
    let state = QueryState::memory();
    let other = assigned(&state, distinct(scan()), None).await.unwrap();
    let error = assigned_lower(total(scan()), &other, false, WHOLE).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::InternalError);
}

#[test]
fn a_table_that_is_read_twice_has_two_names() {
    let names = |root| match source_names(&physical(root)).unwrap() {
        PlanSources::Named(names) => names,
        PlanSources::Unnamed(_) => panic!("named sources"),
    };
    assert_eq!(names(scan()), ["`t`"]);
    assert_eq!(names(joined()), ["`t`", "`t`#2"]);
    // A constant is known by its rows, and no table has such a name.
    let constants = union(vec![range(2), scan(), PhysNode::OneRow, range(3), range(2)]);
    let expected = [
        "range(0, 2, 1)",
        "`t`",
        "one row",
        "range(0, 3, 1)",
        "range(0, 2, 1)#2",
    ];
    assert_eq!(names(constants), expected);
    // A table of that name cannot be taken for the second scan.
    let mut hashed = scan();
    let PhysNode::StreamDeltaScan(plan) = &mut hashed else {
        panic!("a scan of changes");
    };
    plan.scan.scan.source = ReadSource::Table {
        name: vec!["t`#2".to_owned()],
        options: BTreeMap::new(),
        time_travel: None,
    };
    assert_eq!(names(hashed), ["`t``#2`"]);
}

/// What the lowering refuses is refused here too, where the caller can still recompute the view.
#[test]
fn a_scan_the_lowering_refuses_has_no_name() {
    let value = krishiv_common::secret::OptionValue::from_user("ignoreMissingFiles", "false");
    let mut read = scan();
    let PhysNode::StreamDeltaScan(plan) = &mut read else {
        panic!("a scan of changes");
    };
    plan.scan.scan.source = ReadSource::Table {
        name: vec!["t".to_owned()],
        options: BTreeMap::from([("ignoreMissingFiles".to_owned(), value)]),
        time_travel: None,
    };
    let error = source_names(&physical(read)).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivUnsupportedFeature);
}

#[test]
fn a_failed_request_is_not_damaged_state() {
    let unreadable = |cause: KrishivError| {
        KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(cause)
    };
    assert!(state_is_damaged(&unreadable(internal("a bad checksum"))));
    let failed = KrishivError::from(krishiv_common::error::KrishivObjectStoreRequestFailed {
        path: "state".to_owned(),
        attempts: "1".to_owned(),
        reason: "down".to_owned(),
    });
    assert!(!state_is_damaged(&unreadable(failed.clone())));
    assert!(!state_is_damaged(&unreadable(
        internal("read of state").with_cause(failed)
    )));
}
