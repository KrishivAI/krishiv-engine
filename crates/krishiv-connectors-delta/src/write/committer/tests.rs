// SPDX-License-Identifier: Apache-2.0
//! The committer on a copy of the `partitioned` oracle table.

use std::time::Duration;

use super::*;
use crate::commit::prepared::tests::{Env, staged};

fn limits() -> RetryLimits {
    RetryLimits {
        max_attempts: 10,
        timeout: Duration::from_secs(60),
        backoff_min: Duration::from_millis(1),
        backoff_max: Duration::from_millis(4),
    }
}

/// Writes a file named `name` in the table; its log path and store path.
fn file(env: &Env, name: &str) -> (String, Path) {
    let at = env.dir.join("p=a").join(name);
    std::fs::create_dir_all(at.parent().unwrap()).unwrap();
    std::fs::write(&at, b"0123456789").unwrap();
    (
        format!("p=a/{name}"),
        Path::from_absolute_path(&at).unwrap(),
    )
}

#[test]
fn parts_read_from_bytes_commit_once_and_keep_their_files() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let (y, y_file) = file(&env, "y.parquet");
    // A write id alone is found only among the commits after the snapshot; the key is recorded in
    // the table, so it is also found from a snapshot that already holds the first commit.
    let keyed = |path: &str, rows| StagedCommit {
        idempotency_key: Some("k".to_owned()),
        ..staged("w", path, rows)
    };
    let (key, read, a) = committer.prepare(keyed(&x, 3), vec![x_file]).unwrap();
    let (_, _, b) = committer.prepare(keyed(&y, 4), vec![y_file]).unwrap();
    let bytes = [a.to_bytes().unwrap(), b.to_bytes().unwrap()];
    let parts = || {
        bytes
            .iter()
            .map(|b| PreparedCommit::from_bytes(b).unwrap())
            .collect::<Vec<_>>()
    };
    let first = env
        .rt
        .block_on(committer.commit(key.clone(), parts(), read.clone()))
        .unwrap();
    assert!(!first.committed.deduplicated);
    assert_eq!(first.committed.version, snapshot.version() + 1);
    assert_eq!(first.counts.rows.unwrap().inserted, 7);
    let (mut adds, info) = env.log(first.committed.version);
    adds.sort();
    assert_eq!(adds, [x.clone(), y.clone()]);
    assert_eq!(info["operationMetrics"]["numOutputRows"], "7");

    // The same parts again, as after a crash that lost the first answer: no second version, and
    // the files, which the landed version names, stay.
    // From the old snapshot and from the latest one.
    for from in [std::sync::Arc::clone(&snapshot), env.snapshot()] {
        let again = DeltaCommitter::new(&env.engine, "t", &from, limits());
        let result = env
            .rt
            .block_on(again.commit(key.clone(), parts(), read.clone()));
        let version = env.snapshot().version();
        assert!(env.dir.join(&x).exists() && env.dir.join(&y).exists());
        let second = result.unwrap();
        assert_eq!(
            (version, second.committed.version),
            (first.committed.version, first.committed.version)
        );
    }
}

#[test]
fn abort_deletes_only_the_files_of_its_parts() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let (y, _) = file(&env, "y.parquet");
    let (_, _, part) = committer.prepare(staged("w", &x, 3), vec![x_file]).unwrap();
    env.rt.block_on(committer.abort(vec![part]));
    assert!(!env.dir.join(&x).exists());
    assert!(env.dir.join(&y).exists());
    assert_eq!(env.snapshot().version(), snapshot.version());
}
