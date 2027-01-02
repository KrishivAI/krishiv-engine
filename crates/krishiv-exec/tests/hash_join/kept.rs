// SPDX-License-Identifier: Apache-2.0
//! A build kept across probe batches (S13 part B): the rows of the batch join, whatever the batches, one build, and
//! its memory.

use std::sync::Arc;

use arrow_array::{BooleanArray, RecordBatch};
use krishiv_common::error::ErrorClass;
use krishiv_exec::{
    ExecConfig, FnPredicate, HashJoin, JoinType, KeptBuild, KeptProbe, OperatorOutput, Result,
};
use krishiv_memory::{ConsumerHandle, MemoryPool, TreePool};
use krishiv_types::batch::Batch;

use super::util::*;
use super::{Case, Row, case, data, r, schema};

/// Keeps the build of `case` over `build`, in `root`.
async fn keep(case: &Case, build: &[Row], root: &TreePool) -> Result<KeptBuild> {
    let join = HashJoin::try_new(case.spec(None))?;
    let q = query(root, 1, ExecConfig::default());
    let input = scan(&schema(), batches(&data(build), 64));
    join.keep_build(input, &runner(2), &q).await
}

/// A probe task of `kept` whose output batches hold `rows` rows.
fn probe(kept: &KeptBuild, root: &Arc<TreePool>, rows: usize) -> KeptProbe {
    let memory = ConsumerHandle::register(Arc::clone(root) as _, "probe", None);
    let config = ExecConfig {
        batch_size: rows,
        ..ExecConfig::default()
    };
    kept.probe(&config, None, 0, || memory.reservation())
}

/// Every output batch of the probe batch `input`.
fn push(probe: &mut KeptProbe, input: &Batch) -> Vec<Batch> {
    let mut out = Vec::new();
    loop {
        match probe.next(input).unwrap() {
            OperatorOutput::HaveMoreOutput(b) => out.push(b),
            OperatorOutput::NeedMoreInput(b) => {
                out.extend(b);
                return out;
            }
            other => panic!("a probe without spilled partitions returned {other:?}"),
        }
    }
}

fn build_rows() -> Vec<Row> {
    let mut rows: Vec<Row> = (0..300).map(|i| r(Some(i % 100), Some("b"), i)).collect();
    rows.push(r(None, Some("b"), 1_000));
    rows
}

fn probe_rows() -> Vec<Row> {
    (0..400)
        .map(|i| r((i % 9 != 0).then_some(i % 130), Some("p"), i))
        .collect()
}

/// Two tasks probe one build, each with several batches: the rows are the batch join's, with and without a residual
/// condition, and the build's memory goes back with its last user.
#[tokio::test]
async fn several_probe_batches_over_one_build_return_the_rows_of_the_join() {
    let (build, input) = (build_rows(), probe_rows());
    for join_type in [
        JoinType::Inner,
        JoinType::LeftOuter,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        for filter in [false, true] {
            let case = case(join_type, 1, false, filter);
            let root = root(256 * MIB);
            let kept = keep(&case, &build, &root).await.unwrap();
            assert!(root.reserved() > 0, "the kept table's memory is counted");
            let mut tasks = [probe(&kept, &root, 16), probe(&kept, &root, 1_000)];
            drop(kept);
            let mut out = Vec::new();
            for (i, b) in batches(&data(&input), 50).iter().enumerate() {
                out.extend(push(&mut tasks[i % 2], b));
            }
            assert_eq!(
                render(&out),
                case.oracle(&input, &build),
                "{join_type:?}, residual {filter}"
            );
            assert!(root.reserved() > 0, "the tasks still hold the table");
            drop(tasks);
            assert_released(&root);
        }
    }
}

/// An empty table: an outer and an anti join keep every row, the others none.
#[tokio::test]
async fn an_empty_build_is_kept_too() {
    let input = probe_rows();
    for join_type in [JoinType::Inner, JoinType::LeftOuter, JoinType::LeftAnti] {
        let case = case(join_type, 1, false, false);
        let root = root(256 * MIB);
        let kept = keep(&case, &[], &root).await.unwrap();
        let mut task = probe(&kept, &root, 1_000);
        let out = push(&mut task, &Batch::new(data(&input)));
        assert_eq!(render(&out), case.oracle(&input, &[]), "{join_type:?}");
        drop((kept, task));
        assert_released(&root);
    }
}

#[tokio::test]
async fn a_build_that_does_not_fit_fails_and_gives_its_memory_back() {
    let build: Vec<Row> = (0..200_000).map(|i| r(Some(i), Some("b"), i)).collect();
    let root = root_with_floor(2 * MIB, 0);
    let case = case(JoinType::Inner, 1, false, false);
    let error = keep(&case, &build, &root).await.unwrap_err();
    // The refused task reports the refusal, which aborts the query; the other one, if it ends first, the abort.
    assert!(
        matches!(
            error.error_class(),
            ErrorClass::UnableToAcquireMemory | ErrorClass::KrishivQueryAbortedOutOfMemory
        ),
        "{error}"
    );
    assert_released(&root);
}

/// A join that returns build rows by their matches would have rows left when a stream ends.
#[tokio::test]
async fn a_join_that_returns_its_build_rows_is_refused() {
    for join_type in [JoinType::RightOuter, JoinType::FullOuter] {
        let root = root(256 * MIB);
        let case = case(join_type, 1, false, false);
        let error = keep(&case, &build_rows(), &root).await.unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::InternalError, "{error}");
        assert_released(&root);
    }
}

/// A probe of a kept build would leave out the filter the join was fused with.
#[tokio::test]
async fn a_join_that_selects_its_probe_rows_is_refused() {
    let root = root(256 * MIB);
    let case = case(JoinType::Inner, 1, false, false);
    let all = |b: &RecordBatch| Ok(BooleanArray::from(vec![true; b.num_rows()]));
    let join = HashJoin::try_new(case.spec(None)).unwrap();
    let join = join.with_probe_filter(Arc::new(FnPredicate(all))).unwrap();
    let q = query(&root, 1, ExecConfig::default());
    let input = scan(&schema(), batches(&data(&build_rows()), 64));
    let error = join.keep_build(input, &runner(2), &q).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::InternalError, "{error}");
}
