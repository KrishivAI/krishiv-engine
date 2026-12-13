// SPDX-License-Identifier: Apache-2.0
//! The cadence of [`run_rewrite`] over a batch that records its calls.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::*;
use crate::error::{cancelled, internal};

#[derive(Debug, Clone, PartialEq)]
enum Did {
    Commit(Vec<usize>),
    Abort(Vec<usize>),
    Dangling,
}

#[derive(Debug)]
struct Recorder {
    cadence: RewriteCadence,
    did: Mutex<Vec<Did>>,
    /// The commit (by number) that fails.
    bad_commit: Option<usize>,
    commits: AtomicUsize,
}

impl Recorder {
    fn new(max_concurrent: usize, partial: Option<(usize, i64)>) -> Self {
        Self {
            cadence: RewriteCadence {
                max_concurrent,
                partial: partial.map(|(max_commits, max_failed_commits)| PartialProgress {
                    max_commits,
                    max_failed_commits,
                }),
                remove_dangling_deletes: false,
            },
            did: Mutex::default(),
            bad_commit: None,
            commits: AtomicUsize::new(0),
        }
    }

    fn dangling(mut self) -> Self {
        self.cadence.remove_dangling_deletes = true;
        self
    }

    fn did(&self) -> Vec<Did> {
        self.did.lock().unwrap().clone()
    }

    fn record(&self, did: Did) {
        self.did.lock().unwrap().push(did);
    }
}

impl RewriteBatch for Recorder {
    fn cadence(&self) -> RewriteCadence {
        self.cadence
    }

    fn group_sink(&self, _: usize, _: &RowLevelWrite) -> Result<Arc<dyn Sink>> {
        Err(internal("not used".to_owned()))
    }

    fn commit<'a>(&'a self, groups: &'a [usize]) -> BoxFuture<'a, Result<RewriteCommit>> {
        Box::pin(async move {
            self.record(Did::Commit(groups.to_vec()));
            let n = self.commits.fetch_add(1, Ordering::Relaxed);
            if self.bad_commit == Some(n) {
                return Err(internal("commit".to_owned()));
            }
            Ok(RewriteCommit {
                added_files: groups.len(),
            })
        })
    }

    fn abort<'a>(&'a self, groups: &'a [usize]) -> BoxFuture<'a, ()> {
        Box::pin(async move { self.record(Did::Abort(groups.to_vec())) })
    }

    fn remove_dangling_deletes(&self) -> BoxFuture<'_, Result<usize>> {
        Box::pin(async move {
            self.record(Did::Dangling);
            Ok(7)
        })
    }
}

/// `n` groups of two files and 10 bytes.
fn groups(n: usize) -> Vec<RewriteGroup> {
    let group = RewriteGroup {
        files: vec![vec![0], vec![1]],
        input_bytes: 10,
        write_max_file_size: 100,
        expected_output_files: 1,
        cluster: Vec::new(),
    };
    vec![group; n]
}

/// A group and the error its query fails with.
type BadGroup = (usize, fn() -> KrishivError);

/// Runs `n` groups; those in `bad` fail with their error.
async fn call(batch: &Recorder, n: usize, bad: &[BadGroup]) -> Result<RewriteOutcome> {
    let run = |group: usize| -> BoxFuture<'static, Result<()>> {
        let error = bad.iter().find(|(g, _)| *g == group).map(|(_, e)| e());
        Box::pin(async move {
            tokio::task::yield_now().await;
            error.map_or(Ok(()), Err)
        })
    };
    run_rewrite(batch, &groups(n), run, || Ok(())).await
}

fn broken() -> KrishivError {
    internal("broken group".to_owned())
}

#[tokio::test]
async fn one_commit_holds_every_group_without_partial_progress() {
    let batch = Recorder::new(3, None);
    let outcome = call(&batch, 5, &[]).await.unwrap();
    assert_eq!(batch.did(), [Did::Commit(vec![0, 1, 2, 3, 4])]);
    let expected = RewriteOutcome {
        rewritten_files: 10,
        added_files: 5,
        rewritten_bytes: 50,
        ..RewriteOutcome::default()
    };
    assert_eq!(outcome, expected);
}

#[tokio::test]
async fn a_failed_group_commits_nothing_without_partial_progress() {
    let batch = Recorder::new(1, None).dangling();
    let error = call(&batch, 4, &[(2, broken)]).await.unwrap_err();
    assert!(error.to_string().contains("broken group"), "{error}");
    // Group 3 never starts, and dangling deletes stay.
    assert_eq!(batch.did(), [Did::Abort(vec![2]), Did::Abort(vec![0, 1])]);
}

#[tokio::test]
async fn a_failed_group_waits_for_the_running_ones() {
    let batch = Recorder::new(3, None);
    let ended = Arc::new(AtomicUsize::new(0));
    let run = |group: usize| -> BoxFuture<'static, Result<()>> {
        let ended = Arc::clone(&ended);
        Box::pin(async move {
            if group == 0 {
                return Err(broken());
            }
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            ended.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
    };
    let result = run_rewrite(&batch, &groups(6), run, || Ok(())).await;
    assert!(result.is_err());
    assert_eq!(ended.load(Ordering::Relaxed), 2);
    let did = batch.did();
    assert_eq!(did.first(), Some(&Did::Abort(vec![0])));
    assert!(
        matches!(&did[1..], [Did::Abort(rest)] if rest.len() == 2),
        "{did:?}"
    );
}

/// The commit counts of Iceberg's runs (`w2a_goldens.json`, `partial_progress`).
#[tokio::test]
async fn partial_progress_spreads_groups_as_iceberg_does() {
    for (n, max_commits, sizes) in [
        (4, 2, vec![2, 2]),
        (3, 10, vec![1, 1, 1]),
        (5, 4, vec![2, 2, 1]),
    ] {
        let batch = Recorder::new(1, Some((max_commits, 10)));
        let outcome = call(&batch, n, &[]).await.unwrap();
        let commits: Vec<usize> = batch
            .did()
            .iter()
            .map(|d| match d {
                Did::Commit(g) => g.len(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(commits, sizes, "{n} groups, {max_commits} commits");
        assert_eq!(outcome.rewritten_files, 2 * n);
    }
}

#[tokio::test]
async fn missing_commits_fail_the_call_after_its_commits() {
    for (n, max_commits, max_failed, missing) in [(5, 4, 0, 1), (1, 10, -1, 0)] {
        let batch = Recorder::new(1, Some((max_commits, max_failed))).dangling();
        let error = call(&batch, n, &[]).await.unwrap_err();
        let text = format!(
            "partial-progress.enabled is true but {missing} rewrite commits failed. This is more \
             than the maximum allowed failures of {max_failed}. Check the logs"
        );
        assert!(error.to_string().contains(&text), "{error}");
        let commits = batch.commits.load(Ordering::Relaxed);
        assert_eq!(commits, n.div_ceil(2));
        assert!(!batch.did().contains(&Did::Dangling));
    }
}

#[tokio::test]
async fn partial_progress_counts_a_failed_group_and_not_a_failed_commit() {
    let mut batch = Recorder::new(1, Some((4, 4)));
    batch.bad_commit = Some(1);
    let outcome = call(&batch, 4, &[(0, broken)]).await.unwrap();
    let commits = [1, 2, 3].map(|g| Did::Commit(vec![g]));
    let mut expected = vec![Did::Abort(vec![0])];
    expected.extend(commits);
    assert_eq!(batch.did(), expected);
    // Group 2's commit failed: its files are in no count.
    let expected = RewriteOutcome {
        rewritten_files: 4,
        added_files: 2,
        rewritten_bytes: 20,
        failed_files: 2,
        removed_delete_files: 0,
    };
    assert_eq!(outcome, expected);
}

#[tokio::test]
async fn a_cancelled_group_stops_partial_progress() {
    let batch = Recorder::new(1, Some((2, 2))).dangling();
    let error = call(&batch, 6, &[(4, cancelled)]).await.unwrap_err();
    assert!(is_cancelled(&error), "{error}");
    let expected = [
        Did::Commit(vec![0, 1, 2]),
        Did::Abort(vec![4]),
        Did::Abort(vec![3]),
    ];
    assert_eq!(batch.did(), expected);
}

/// A cancellation that no running query sees still stops the commit.
#[tokio::test]
async fn a_cancelled_statement_does_not_commit() {
    for partial in [None, Some((1, 1))] {
        let batch = Recorder::new(1, partial);
        let stop = Arc::new(AtomicBool::new(false));
        let run = |group: usize| -> BoxFuture<'static, Result<()>> {
            let stop = Arc::clone(&stop);
            Box::pin(async move {
                stop.store(group == 1, Ordering::Relaxed);
                Ok(())
            })
        };
        let check = || match stop.load(Ordering::Relaxed) {
            true => Err(cancelled()),
            false => Ok(()),
        };
        let error = run_rewrite(&batch, &groups(2), run, check).await;
        assert!(is_cancelled(&error.unwrap_err()));
        assert_eq!(batch.did(), [Did::Abort(vec![0, 1])]);
    }
}

#[tokio::test]
async fn dangling_deletes_are_removed_last_and_without_groups() {
    let batch = Recorder::new(1, None).dangling();
    let outcome = call(&batch, 1, &[]).await.unwrap();
    assert_eq!(batch.did(), [Did::Commit(vec![0]), Did::Dangling]);
    assert_eq!(outcome.removed_delete_files, 7);

    let batch = Recorder::new(1, Some((1, -1))).dangling();
    let outcome = call(&batch, 0, &[]).await.unwrap();
    assert_eq!(batch.did(), [Did::Dangling]);
    assert_eq!(outcome.removed_delete_files, 7);
}
