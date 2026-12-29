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
        own_commit: false,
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

#[test]
fn abort_keeps_the_files_of_a_part_read_back_from_bytes() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let (_, _, part) = committer.prepare(keyed("w", &x), vec![x_file]).unwrap();
    env.rt.block_on(committer.abort(vec![recovered(&part)]));
    assert!(env.dir.join(&x).exists());
}

#[test]
fn abort_leaves_the_log_and_other_tables_alone() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let commit_file = env.dir.join("_delta_log/00000000000000000000.json");
    let other = env.dir.with_file_name("other.parquet");
    std::fs::write(&other, b"0123456789").unwrap();
    assert!(commit_file.exists());
    let files = vec![
        Path::from_absolute_path(&commit_file).unwrap(),
        Path::from_absolute_path(&other).unwrap(),
        x_file,
    ];
    let (_, _, part) = committer.prepare(staged("w", &x, 3), files).unwrap();
    env.rt.block_on(committer.abort(vec![part]));
    assert!(commit_file.exists() && other.exists());
    assert!(!env.dir.join(&x).exists());
}

/// `part` as another process reads it.
fn recovered(part: &PreparedCommit) -> PreparedCommit {
    PreparedCommit::from_bytes(&part.to_bytes().unwrap()).unwrap()
}

/// An append of `path` under the user key `k`.
fn keyed(write_id: &str, path: &str) -> StagedCommit {
    StagedCommit {
        idempotency_key: Some("k".to_owned()),
        ..staged(write_id, path, 3)
    }
}

#[test]
fn a_commit_of_unknown_outcome_keeps_its_files() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let (key, read, part) = committer.prepare(staged("w", &x, 3), vec![x_file]).unwrap();
    // The put fails and no commit is seen after it, but the store may still finish it.
    env.fail_commit(snapshot.version() + 1, false);
    let failure = env
        .rt
        .block_on(committer.commit(key, vec![part], read))
        .unwrap_err();
    assert!(!failure.not_landed);
    assert_eq!(
        failure.error.error_class().name(),
        "KRISHIV_DELTA_COMMIT_STATE_UNKNOWN"
    );
    assert_eq!(env.snapshot().version(), snapshot.version());
    assert!(env.dir.join(&x).exists());
}

#[test]
fn a_commit_that_surely_failed_deletes_fresh_files_only() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let removing = |write_id: &str, path: &str| StagedCommit {
        removes: vec![env.first_file(&snapshot)],
        ..staged(write_id, path, 3)
    };
    let (won, won_file) = file(&env, "won.parquet");
    let (key, read, part) = committer
        .prepare(removing("w0", &won), vec![won_file])
        .unwrap();
    env.rt
        .block_on(committer.commit(key, vec![part], read))
        .unwrap();
    // Both of these remove the file the first commit removed.
    let (x, x_file) = file(&env, "x.parquet");
    let (y, y_file) = file(&env, "y.parquet");
    let (key, read, part) = committer.prepare(removing("w1", &x), vec![x_file]).unwrap();
    let failure = env
        .rt
        .block_on(committer.commit(key, vec![part], read))
        .unwrap_err();
    assert!(failure.not_landed, "{}", failure.error);
    let (key, read, part) = committer.prepare(removing("w2", &y), vec![y_file]).unwrap();
    let failure = env
        .rt
        .block_on(committer.commit(key, vec![recovered(&part)], read))
        .unwrap_err();
    assert!(failure.not_landed, "{}", failure.error);
    assert_eq!(env.snapshot().version(), snapshot.version() + 1);
    assert!(env.dir.join(&won).exists());
    assert!(!env.dir.join(&x).exists());
    // Its owner still has the bytes and may try again.
    assert!(env.dir.join(&y).exists());
}

#[test]
fn parts_that_cannot_be_merged_leave_no_files() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let (key, read, a) = committer
        .prepare(staged("w", &x, 3), vec![x_file.clone()])
        .unwrap();
    let (_, _, b) = committer.prepare(staged("w", &x, 3), vec![x_file]).unwrap();
    let failure = env
        .rt
        .block_on(committer.commit(key, vec![a, b], read))
        .unwrap_err();
    assert!(failure.not_landed);
    assert!(!env.dir.join(&x).exists());
}

#[test]
fn a_second_attempt_under_a_landed_key_deletes_its_own_files() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let (key, read, part) = committer.prepare(keyed("w1", &x), vec![x_file]).unwrap();
    env.rt
        .block_on(committer.commit(key, vec![part], read))
        .unwrap();
    let (y, y_file) = file(&env, "y.parquet");
    let (key, read, part) = committer.prepare(keyed("w2", &y), vec![y_file]).unwrap();
    let second = env
        .rt
        .block_on(committer.commit(key, vec![part], read))
        .unwrap();
    assert!(second.committed.deduplicated);
    assert!(env.dir.join(&x).exists());
    assert!(!env.dir.join(&y).exists());
}

#[test]
fn a_repeat_deletes_only_what_the_landed_commit_does_not_name() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let (stray, stray_file) = file(&env, "stray.parquet");
    let (key, read, part) = committer
        .prepare(keyed("w", &x), vec![x_file, stray_file])
        .unwrap();
    let again = recovered(&part);
    env.rt
        .block_on(committer.commit(key.clone(), vec![part], read.clone()))
        .unwrap();
    assert!(env.dir.join(&stray).exists());
    let second = env
        .rt
        .block_on(committer.commit(key, vec![again], read))
        .unwrap();
    assert_eq!(second.committed.version, snapshot.version() + 1);
    assert!(env.dir.join(&x).exists());
    assert!(!env.dir.join(&stray).exists());
}

#[test]
fn a_commit_whose_answer_was_lost_keeps_the_files_it_names() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let (stray, stray_file) = file(&env, "stray.parquet");
    let (key, read, part) = committer
        .prepare(staged("w", &x, 3), vec![x_file, stray_file])
        .unwrap();
    env.fail_commit(snapshot.version() + 1, true);
    let done = env
        .rt
        .block_on(committer.commit(key, vec![part], read))
        .unwrap();
    assert!(done.committed.found_by_landed_check);
    assert!(env.dir.join(&x).exists());
    assert!(!env.dir.join(&stray).exists());
}

/// A repeat from the latest snapshot, after `change` was made to a table whose version
/// `landed` is the first commit: whether it was deduplicated, and whether the stray file stayed.
fn repeat_after(change: impl FnOnce(&Env, u64)) -> (bool, bool) {
    let env = Env::new();
    let snapshot = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
    let (x, x_file) = file(&env, "x.parquet");
    let (stray, stray_file) = file(&env, "stray.parquet");
    let (key, read, part) = committer
        .prepare(keyed("w", &x), vec![x_file, stray_file])
        .unwrap();
    let again = recovered(&part);
    let first = env
        .rt
        .block_on(committer.commit(key.clone(), vec![part], read.clone()))
        .unwrap();
    change(&env, first.committed.version);
    let latest = env.snapshot();
    let committer = DeltaCommitter::new(&env.engine, "t", &latest, limits());
    let second = env
        .rt
        .block_on(committer.commit(key, vec![again], read))
        .unwrap();
    assert!(env.dir.join(&x).exists());
    (second.committed.deduplicated, env.dir.join(&stray).exists())
}

#[test]
fn a_landed_commit_that_cannot_be_read_keeps_every_file() {
    assert_eq!(repeat_after(|_, _| {}), (true, false));
    // It names a file outside the table, as a shallow clone's does.
    let outside = |env: &Env, landed: u64| {
        let at = env.dir.join(format!("_delta_log/{landed:020}.json"));
        let mut text = std::fs::read_to_string(&at).unwrap();
        text.push_str("{\"cdc\":{\"path\":\"file:///elsewhere/c.parquet\",\"partitionValues\":{},\"size\":1,\"dataChange\":false}}\n");
        std::fs::write(&at, text).unwrap();
    };
    assert_eq!(repeat_after(outside), (true, true));
}

#[test]
fn a_landed_commit_too_far_back_keeps_every_file() {
    let later = |env: &Env, _: u64| {
        for i in 0..WINNERS_PER_READ {
            let snapshot = env.snapshot();
            let committer = DeltaCommitter::new(&env.engine, "t", &snapshot, limits());
            let (path, at) = file(env, &format!("later{i}.parquet"));
            let (key, read, part) = committer
                .prepare(staged(&format!("later{i}"), &path, 1), vec![at])
                .unwrap();
            env.rt
                .block_on(committer.commit(key, vec![part], read))
                .unwrap();
        }
    };
    assert_eq!(repeat_after(later), (true, true));
}
