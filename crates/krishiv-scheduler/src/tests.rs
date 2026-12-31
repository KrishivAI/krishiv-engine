// SPDX-License-Identifier: Apache-2.0
//! Tests for the stage planner: cutting a plan at exchanges, task counts per stage and refused plans.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;
use krishiv_exec::physical::{
    ExchangeId, ExchangePlan, ExprEnv, HashScheme, Partitioning, PhysNode, PhysicalPlan, RangeNode,
    SharedId, SharedPlan,
};
use krishiv_exec::planner::ExplainNode;
use krishiv_plan::AttrId;

use crate::{Stage, fragment};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

pub(crate) fn env() -> ExprEnv {
    ExprEnv {
        ansi: true,
        legacy_statistical_aggregate: false,
        zone: Some(0),
        zone_name: None,
        query_start_micros: 0,
        user: Arc::from("u"),
        map_key_dedup_last_win: false,
        legacy_java_charsets: false,
        legacy_coding_error_action: false,
        legacy_time_parser: false,
        exception_time_parser: false,
        no_second_offsets: false,
        binary_output_style: None,
        spark_version: None,
    }
}

fn range() -> PhysNode {
    PhysNode::Range(RangeNode {
        start: 0,
        end: 10,
        step: 1,
        num_slices: None,
        output: AttrId(1),
    })
}

fn exchange(id: u64, input: PhysNode, partitioning: Partitioning) -> PhysNode {
    PhysNode::Exchange(ExchangePlan {
        schema: None,
        id: ExchangeId(id),
        input: Box::new(input),
        partitioning,
        filters: Vec::new(),
    })
}

fn hash() -> Partitioning {
    Partitioning::Hash {
        keys: vec![0],
        scheme: HashScheme::KeyGroupV1,
    }
}

fn plan(root: PhysNode) -> PhysicalPlan {
    PhysicalPlan::new(root, schema(), ExplainNode::leaf("Root", ""), env())
}

fn schemas(ids: &[u64]) -> BTreeMap<ExchangeId, SchemaRef> {
    ids.iter().map(|i| (ExchangeId(*i), schema())).collect()
}

/// Every exchange id in `n`, and every exchange source id.
fn ids(n: &PhysNode) -> (Vec<u64>, Vec<u64>) {
    let (mut exchanges, mut sources) = (Vec::new(), Vec::new());
    let mut stack = vec![n];
    while let Some(m) = stack.pop() {
        match m {
            PhysNode::Exchange(e) => exchanges.push(e.id.0),
            PhysNode::ExchangeSource { id, .. } => sources.push(id.0),
            _ => {}
        }
        stack.extend(m.children());
    }
    exchanges.sort_unstable();
    sources.sort_unstable();
    (exchanges, sources)
}

fn output(s: &Stage) -> Option<u64> {
    s.output.as_ref().map(|(id, _)| id.0)
}

#[test]
fn every_exchange_is_cut_and_stages_come_before_their_readers() {
    // Union(Exchange 2 (Hash, Exchange 1 (Broadcast, range)), Exchange 3 (Single, range))
    let root = PhysNode::Union {
        inputs: vec![
            exchange(2, exchange(1, range(), Partitioning::Broadcast), hash()),
            exchange(3, range(), Partitioning::Single),
        ],
    };
    let stages = fragment(&plan(root), &schemas(&[1, 2, 3])).unwrap();
    assert_eq!(
        stages.iter().map(output).collect::<Vec<_>>(),
        vec![Some(1), Some(2), Some(3), None]
    );
    for (i, s) in stages.iter().enumerate() {
        assert_eq!(s.id, i);
        for input in &s.inputs {
            assert!(input.stage < s.id);
            assert_eq!(output(&stages[input.stage]), Some(input.exchange.0));
        }
        // A map stage's fragment holds exactly its own exchange.
        let (exchanges, _) = ids(s.plan.root());
        assert_eq!(exchanges, output(s).into_iter().collect::<Vec<_>>());
    }
    assert_eq!(ids(stages[1].plan.root()).1, vec![1]);
    assert_eq!(ids(stages[3].plan.root()), (vec![], vec![2, 3]));
    // The range stages slice a range and the root reads a gather by its
    // rows: each runs whole. Stage 1 reads only a broadcast.
    assert_eq!(
        stages.iter().map(|s| s.single).collect::<Vec<_>>(),
        vec![true, false, true, true]
    );
    assert!(stages.iter().all(|s| !s.scans));
}

#[test]
fn a_hash_stage_without_whole_inputs_may_run_as_many_tasks() {
    let root = exchange(
        3,
        PhysNode::Union {
            inputs: vec![exchange(1, range(), hash()), exchange(2, range(), hash())],
        },
        Partitioning::Single,
    );
    let stages = fragment(&plan(root), &schemas(&[1, 2, 3])).unwrap();
    // Stage 2 writes the gather; it reads two hash exchanges and holds
    // nothing that must run whole.
    assert_eq!(stages.len(), 4);
    assert!(!stages[2].single);
    assert_eq!(stages[2].inputs.len(), 2);
    assert!(stages[2].inputs.iter().all(|i| !i.subquery));
    // The root only reads the gather: one task.
    assert!(stages[3].single);
}

#[test]
fn a_one_row_branch_beside_a_hash_read_runs_as_one_task() {
    // `SELECT k FROM t GROUP BY k UNION ALL SELECT 0 ORDER BY k`: the
    // constant branch would come once per task of the stage writing the
    // range exchange.
    let root = exchange(
        2,
        PhysNode::Union {
            inputs: vec![exchange(1, range(), hash()), PhysNode::OneRow],
        },
        Partitioning::Single,
    );
    let stages = fragment(&plan(root), &schemas(&[1, 2])).unwrap();
    assert_eq!(stages.len(), 3);
    assert!(stages[1].single);
}

#[test]
fn a_fragment_is_not_cut_again() {
    let source = PhysNode::ExchangeSource {
        id: ExchangeId(9),
        partitioning: hash(),
        schema: schema(),
    };
    let e = fragment(&plan(exchange(1, source, hash())), &schemas(&[1])).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError, "{e}");
}

#[test]
fn unpinned_hash_exchanges_and_missing_schemas_are_refused() {
    let unpinned = exchange(
        1,
        range(),
        Partitioning::Hash {
            keys: vec![0],
            scheme: HashScheme::Unpinned,
        },
    );
    let e = fragment(&plan(unpinned), &schemas(&[1])).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    let e = fragment(&plan(exchange(1, range(), hash())), &schemas(&[])).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError, "{e}");
}

/// A hash exchange on a key the routing hash cannot hash is refused when the
/// plan is cut, before any task runs (it would fail mid-query on the map
/// side); an unknown key column is an internal error.
#[test]
fn hash_exchanges_on_keys_the_routing_hash_cannot_hash_are_refused() {
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    for key in [
        DataType::List(Arc::clone(&item)),
        DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()),
        DataType::Decimal256(76, 0),
    ] {
        let input: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", key.clone(), true),
        ]));
        let two = Partitioning::Hash {
            keys: vec![0, 1],
            scheme: HashScheme::KeyGroupV1,
        };
        let inputs = BTreeMap::from([(ExchangeId(1), input)]);
        let e = fragment(&plan(exchange(1, range(), two)), &inputs).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{key}: {e}"
        );
        assert!(e.to_string().contains("column `k`"), "{e}");
        // The first key alone routes.
        assert!(fragment(&plan(exchange(1, range(), hash())), &inputs).is_ok());
    }
    // Version 2 covers a nested key, so its plan is cut; no version covers a
    // decimal over 38 digits.
    for (key, cut) in [
        (DataType::List(Arc::clone(&item)), true),
        (
            DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()),
            true,
        ),
        (DataType::Decimal256(76, 0), false),
    ] {
        let input: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", key.clone(), true),
        ]));
        let two = Partitioning::Hash {
            keys: vec![0, 1],
            scheme: HashScheme::KeyGroupV2,
        };
        let inputs = BTreeMap::from([(ExchangeId(1), input)]);
        let got = fragment(&plan(exchange(1, range(), two)), &inputs);
        assert_eq!(got.is_ok(), cut, "{key}");
    }
    let past = Partitioning::Hash {
        keys: vec![3],
        scheme: HashScheme::KeyGroupV1,
    };
    let e = fragment(&plan(exchange(1, range(), past)), &schemas(&[1])).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError, "{e}");
}

/// The partitions of a hash exchange are as many as its reader's tasks, so it
/// has one reader. Every reader of a broadcast reads all of it.
#[test]
fn a_second_reader_of_an_exchange_is_refused_unless_it_reads_all() {
    let twice = |p: Partitioning| {
        let root = PhysNode::Union {
            inputs: vec![
                exchange(1, range(), p.clone()),
                exchange(2, exchange(1, range(), p), hash()),
            ],
        };
        let stages = fragment(&plan(root), &schemas(&[1, 2])).unwrap();
        crate::stage_tasks(&stages, 4, None)
    };
    for p in [hash(), Partitioning::RoundRobin, Partitioning::Single] {
        let e = twice(p).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::InternalError);
        assert!(
            e.to_string().contains("exchange 1") && e.to_string().contains("more than one reader"),
            "{e}"
        );
    }
    twice(Partitioning::Broadcast).unwrap();
    twice(Partitioning::Kept { ordered: false }).unwrap();
}

/// A kept exchange has one partition per task that writes it, dealt to the
/// tasks a hash exchange gives its reader.
#[test]
fn a_kept_exchange_takes_its_partitions_from_its_writers() {
    // Hash exchange 1 -> 4 tasks writing kept exchange 2 -> a stage that also
    // reads hash exchange 3 and writes 4.
    let kept = exchange(
        2,
        exchange(1, range(), hash()),
        Partitioning::Kept { ordered: false },
    );
    let reader = PhysNode::Union {
        inputs: vec![kept, exchange(3, range(), hash())],
    };
    let stages = fragment(&plan(exchange(4, reader, hash())), &schemas(&[1, 2, 3, 4])).unwrap();
    let tasks = crate::stage_tasks(&stages, 4, None).unwrap();
    let of = |id: u64| {
        let stage = stages.iter().find(|s| output(s) == Some(id)).unwrap();
        &tasks[stage.id]
    };
    assert_eq!(of(2).len(), 4);
    assert!(of(2).iter().all(|t| t.output == Some(4)));
    assert_eq!(of(4).len(), 4);
    for (t, task) in (0..).zip(of(4)) {
        let read = &task.exchanges[&ExchangeId(2)];
        assert_eq!((read.maps, &read.reduce), (4, &vec![t]));
        assert_eq!(task.exchanges[&ExchangeId(3)].reduce, vec![t]);
    }
}

fn shared(id: u64, deterministic: bool) -> SharedPlan {
    SharedPlan {
        id: SharedId(id),
        plan: exchange(5, range(), hash()),
        explain: ExplainNode::leaf("Shared", ""),
        deterministic,
        ordered: false,
        schema: schemas(&[5]).remove(&ExchangeId(5)),
    }
}

fn read(id: u64) -> PhysNode {
    PhysNode::SharedRead {
        id: SharedId(id),
        layout: vec![AttrId(1)],
    }
}

/// The body of a shared plan is one stage, whatever number of stages read it
/// and whether or not a second run would give the same rows.
#[test]
fn a_shared_plan_is_one_stage_that_its_readers_share() {
    for deterministic in [true, false] {
        // Read on both sides of an exchange.
        let root = PhysNode::Union {
            inputs: vec![read(4), exchange(1, read(4), hash())],
        };
        let p = plan(root)
            .with_shared(vec![shared(4, deterministic)])
            .unwrap();
        let stages = fragment(&p, &schemas(&[1, 5])).unwrap();
        // The body's own exchange, the body, exchange 1 and the root.
        assert_eq!(stages.len(), 4);
        assert!(stages.iter().all(|s| s.plan.shared().is_empty()));
        assert_eq!(output(&stages[0]), Some(5));
        let (kept, partitioning) = stages[1].output.clone().unwrap();
        assert_eq!(partitioning, Partitioning::Kept { ordered: false });
        assert!(![1, 5].contains(&kept.0), "{kept:?} is taken");
        for reader in &stages[2..] {
            let input = reader.inputs.iter().find(|i| i.exchange == kept).unwrap();
            assert_eq!((input.stage, input.dealt), (1, true));
        }
        // Each partition of the body goes to one task of the reading stage.
        let tasks = crate::stage_tasks(&stages, 4, None).unwrap();
        assert_eq!(tasks[1].len(), 4);
        let read: Vec<_> = tasks[2]
            .iter()
            .map(|t| t.exchanges[&kept].reduce.clone())
            .collect();
        assert_eq!(read, vec![vec![0], vec![1], vec![2], vec![3]]);
        assert_eq!(tasks[3][0].exchanges[&kept].reduce, vec![0, 1, 2, 3]);
    }
}

/// Rows kept in order are read by one task, in the order of the partitions.
#[test]
fn an_ordered_shared_plan_is_read_by_one_task() {
    let body = SharedPlan {
        ordered: true,
        ..shared(4, true)
    };
    let reader = PhysNode::Union {
        inputs: vec![read(4), exchange(3, range(), hash())],
    };
    let p = plan(exchange(1, reader, hash()))
        .with_shared(vec![body])
        .unwrap();
    let stages = fragment(&p, &schemas(&[1, 3, 5])).unwrap();
    let at = stages.iter().position(|s| output(s) == Some(1)).unwrap();
    let kept = stages[at].inputs[0].exchange;
    let tasks = crate::stage_tasks(&stages, 4, None).unwrap();
    let read: Vec<_> = tasks[at]
        .iter()
        .map(|t| t.exchanges[&kept].reduce.clone())
        .collect();
    assert_eq!(read, vec![vec![0, 1, 2, 3], vec![], vec![], vec![]]);
}

/// A shared plan without columns cannot be cut.
#[test]
fn a_shared_plan_without_a_schema_is_refused() {
    let body = SharedPlan {
        schema: None,
        ..shared(4, true)
    };
    let p = plan(exchange(1, read(4), hash()))
        .with_shared(vec![body])
        .unwrap();
    let e = fragment(&p, &schemas(&[1, 5])).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
    assert!(e.to_string().contains("no schema"), "{e}");
}

/// Partitions are dealt in runs of about the same bytes, each once, in order.
#[test]
fn partitions_are_dealt_by_their_bytes() {
    let deal = crate::stages::deal_partitions;
    assert_eq!(deal(&[1, 1, 1, 1], 2), vec![vec![0, 1], vec![2, 3]]);
    assert_eq!(deal(&[6, 1, 1, 4], 2), vec![vec![0], vec![1, 2, 3]]);
    assert_eq!(deal(&[0, 0, 0], 3), vec![vec![0], vec![1], vec![2]]);
    assert_eq!(deal(&[5], 3), vec![vec![], vec![0], vec![]]);
    assert_eq!(deal(&[], 2), vec![Vec::<u32>::new(), vec![]]);
    let max = u64::MAX;
    assert_eq!(deal(&[max, max, 0], 2), vec![vec![0], vec![1, 2]]);
    for tasks in 1..7 {
        for seed in 0..50_u64 {
            let sizes: Vec<u64> = (0..seed % 11)
                .map(|i| (seed * 37 + i * i * 13) % 17)
                .collect();
            let dealt = deal(&sizes, tasks);
            assert_eq!(dealt.len(), tasks as usize);
            let all: Vec<u32> = dealt.into_iter().flatten().collect();
            let want: Vec<u32> = (0..u32::try_from(sizes.len()).unwrap()).collect();
            assert_eq!(all, want, "{sizes:?} to {tasks}");
        }
    }
}

#[test]
fn fragments_round_trip_through_the_plan_codec() {
    let root = PhysNode::Union {
        inputs: vec![
            exchange(2, exchange(1, range(), Partitioning::Broadcast), hash()),
            exchange(3, range(), Partitioning::Single),
        ],
    };
    for s in fragment(&plan(root), &schemas(&[1, 2, 3])).unwrap() {
        let bytes = krishiv_plan_codec::encode(&s.plan).unwrap();
        let back = krishiv_plan_codec::decode(&bytes).unwrap();
        assert_eq!(back.root(), s.plan.root());
    }
}

fn scan(id: u64) -> PhysNode {
    PhysNode::Scan(krishiv_exec::physical::ScanNode {
        decided: None,
        id: krishiv_exec::physical::ScanId(id),
        scan: krishiv_plan::Scan {
            variant_requests: Vec::new(),
            source: krishiv_plan::ReadSource::Table {
                time_travel: None,
                name: vec!["t".to_owned()],
                options: BTreeMap::new(),
            },
            output: vec![krishiv_plan::BoundColumn {
                id: AttrId(id),
                name: "id".to_owned(),
                data_type: krishiv_types::DataType::Long,
                nullable: false,
            }],
            version: None,
        },
        projection: vec![krishiv_io::ColumnPath::new("id")],
        filter: None,
        runtime_filters: Vec::new(),
        row_stage: krishiv_exec::RowStageSettings::default(),
        row_id: false,
    })
}

/// Review m3 of T176 unit 1: a stage lists the scans its tasks may split
/// (the streaming side), and dealt splits for any other scan are refused,
/// since a dealt build side would lose rows.
#[test]
fn only_streaming_scans_are_dealt() {
    use krishiv_exec::physical::{
        HashJoinPlan, JoinDistribution, PhysicalPlan as Fragment, ScanId, ScanSplits,
    };

    let join = PhysNode::HashJoin(HashJoinPlan {
        probe: Box::new(scan(1)),
        build: Box::new(scan(2)),
        join_type: krishiv_exec::JoinType::Inner,
        probe_keys: vec![0],
        build_keys: vec![0],
        null_safe: vec![false],
        residual: None,
        single_match: false,
        distinct_build: false,
        runtime_filters: Vec::new(),
        distribution: JoinDistribution::Broadcast,
        select: None,
    });
    let stages = fragment(&plan(exchange(1, join, hash())), &schemas(&[1])).unwrap();
    let map = &stages[0];
    assert_eq!(
        map.dealable.iter().copied().collect::<Vec<_>>(),
        vec![ScanId(1)]
    );

    #[derive(Debug)]
    struct Deal(u64);
    impl crate::StageSplits for Deal {
        fn splits(
            &self,
            _fragment: &Fragment,
            _tasks: u32,
        ) -> Result<Option<Vec<BTreeMap<ScanId, ScanSplits>>>, krishiv_common::error::KrishivError>
        {
            let none = ScanSplits::Files {
                files: Arc::from(Vec::new()),
                partitions: Vec::new(),
            };
            Ok(Some(vec![BTreeMap::from([(ScanId(self.0), none)]); 2]))
        }
    }
    let tasks = crate::stage_tasks(&stages, 4, Some(&Deal(1))).unwrap();
    assert_eq!(tasks[0].len(), 2);
    let e = crate::stage_tasks(&stages, 4, Some(&Deal(2))).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
    assert!(e.message().contains("scan 2"), "{e}");
}

/// A task without an entry for a streaming scan would read it whole.
#[test]
fn a_deal_that_misses_a_scan_of_one_task_is_refused() {
    use krishiv_common::error::KrishivError;
    use krishiv_exec::physical::{ScanId, ScanSplits};

    #[derive(Debug)]
    struct Missing;
    impl crate::StageSplits for Missing {
        fn splits(
            &self,
            _: &PhysicalPlan,
            _: u32,
        ) -> Result<Option<Vec<BTreeMap<ScanId, ScanSplits>>>, KrishivError> {
            let empty = ScanSplits::Files {
                files: Arc::from(Vec::new()),
                partitions: Vec::new(),
            };
            Ok(Some(vec![
                BTreeMap::from([(ScanId(1), empty)]),
                BTreeMap::new(),
            ]))
        }
    }
    let stages = fragment(&plan(exchange(1, scan(1), hash())), &schemas(&[1])).unwrap();
    let e = crate::stage_tasks(&stages, 4, Some(&Missing)).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
    assert!(e.to_string().contains("task 1 for scan 1"), "{e}");
}

/// The streaming side of a sort-merge or nested-loop join is its probe:
/// only those scans may be dealt.
#[test]
fn streaming_scans_follow_every_join_kind_to_its_probe() {
    use krishiv_exec::physical::{NestedLoopPlan, ScanId, SortMergeJoinPlan};

    let nested = PhysNode::NestedLoopJoin(NestedLoopPlan {
        probe: Box::new(scan(1)),
        build: Box::new(scan(2)),
        join_type: krishiv_exec::JoinType::Inner,
        residual: None,
        marks: None,
        probe_schema: None,
    });
    let merge = PhysNode::SortMergeJoin(SortMergeJoinPlan {
        probe: Box::new(nested),
        build: Box::new(scan(3)),
        join_type: krishiv_exec::JoinType::Inner,
        probe_keys: vec![0],
        build_keys: vec![0],
        null_safe: vec![false],
        residual: None,
        single_match: false,
        as_of: None,
    });
    let ids: Vec<ScanId> = crate::streaming_scans(&merge)
        .iter()
        .map(|s| s.id)
        .collect();
    assert_eq!(ids, vec![ScanId(1)]);
}

/// A nested loop that returns build rows (right or full outer) runs as one
/// task even where it reads a hash exchange: each task would emit the
/// unmatched build rows of the whole broadcast (design P2-T052b §2.2). This
/// holds for an unsplit join (`marks: None`); the split form is
/// `split_nested_loops` (`tests/nested_split.rs`). An inner nested loop over
/// the same inputs may run as many tasks.
#[test]
fn a_build_preserving_nested_loop_runs_as_one_task() {
    use krishiv_exec::JoinType;
    use krishiv_exec::physical::NestedLoopPlan;

    let stage = |join_type: JoinType| {
        let nested = PhysNode::NestedLoopJoin(NestedLoopPlan {
            probe: Box::new(exchange(1, range(), hash())),
            build: Box::new(exchange(2, range(), Partitioning::Broadcast)),
            join_type,
            residual: None,
            marks: None,
            probe_schema: None,
        });
        let root = exchange(3, nested, Partitioning::Single);
        let stages = fragment(&plan(root), &schemas(&[1, 2, 3])).unwrap();
        assert_eq!(stages.len(), 4);
        // Stage 2 holds the join: it reads exchanges 1 and 2, writes 3.
        assert_eq!(output(&stages[2]), Some(3));
        stages[2].single
    };
    assert!(stage(JoinType::RightOuter));
    assert!(stage(JoinType::FullOuter));
    assert!(!stage(JoinType::Inner));
    assert!(!stage(JoinType::LeftOuter));
}

/// VS-1 note r7: a scan keeps Spark's dynamic partition pruning mark when the
/// join that publishes the filter runs in the same fragment, so the scan waits
/// for it; a filter that crosses stages loses the mark.
#[test]
fn the_pruning_mark_stays_only_beside_its_producer() {
    use krishiv_exec::physical::{
        HashJoinPlan, JoinDistribution, JoinFilterPlan, ScanRuntimeFilter,
    };
    use krishiv_io::{FilterId, KeyFilterOptions};

    let marked = || {
        let PhysNode::Scan(mut s) = scan(1) else {
            unreachable!("scan() builds a scan");
        };
        s.runtime_filters.push(ScanRuntimeFilter {
            id: FilterId(7),
            column: krishiv_io::ColumnPath::new("id"),
            key_type: DataType::Int64,
            spark_dpp: true,
        });
        PhysNode::Scan(s)
    };
    let join = |probe: PhysNode, build: PhysNode| {
        PhysNode::HashJoin(HashJoinPlan {
            probe: Box::new(probe),
            build: Box::new(build),
            join_type: krishiv_exec::JoinType::Inner,
            probe_keys: vec![0],
            build_keys: vec![0],
            null_safe: vec![false],
            residual: None,
            single_match: false,
            distinct_build: false,
            runtime_filters: vec![JoinFilterPlan {
                id: FilterId(7),
                key: 0,
                options: KeyFilterOptions::default(),
                column: None,
            }],
            distribution: JoinDistribution::Broadcast,
            select: None,
        })
    };
    let mark = |stages: &[Stage]| -> Vec<bool> {
        stages
            .iter()
            .flat_map(|s| crate::streaming_scans(s.plan.root()))
            .flat_map(|s| s.runtime_filters.iter().map(|f| f.spark_dpp))
            .collect()
    };

    let same = join(marked(), exchange(2, range(), Partitioning::Broadcast));
    let stages = fragment(&plan(exchange(1, same, hash())), &schemas(&[1, 2])).unwrap();
    assert_eq!(mark(&stages), vec![true]);

    let crossing = join(
        exchange(3, marked(), hash()),
        exchange(2, range(), Partitioning::Broadcast),
    );
    let stages = fragment(&plan(exchange(1, crossing, hash())), &schemas(&[1, 2, 3])).unwrap();
    assert_eq!(mark(&stages), vec![false]);
}
