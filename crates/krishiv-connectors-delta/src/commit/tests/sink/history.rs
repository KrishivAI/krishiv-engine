// SPDX-License-Identifier: Apache-2.0
//! A commit whose answer or race was lost while log cleanup removed versions it has to read:
//! nobody can say whose commit a removed version was, so the outcome is unknown unless this
//! write's own commit is still in the log.

use super::*;

/// A blind append of one file by the write `w`.
fn append() -> StagedCommit {
    staged("w", vec![add("w.parquet", Some("x"))], ReadSet::default())
}

fn log_file(dir: &Path, version: u64) -> PathBuf {
    dir.join(format!("_delta_log/{version:020}.json"))
}

/// Another writer's append at `version`, from a hook.
fn other_commit(dir: &Path, version: u64) {
    let text: String = other_append(&format!("o{version}.parquet"), "y")
        .iter()
        .map(|a| format!("{a}\n"))
        .collect();
    std::fs::write(log_file(dir, version), text).unwrap();
}

fn assert_unknown(result: Result<Committed, KrishivError>, missing: u64) {
    let (c, m) = class(result);
    assert_eq!(c, ErrorClass::KrishivDeltaCommitStateUnknown, "{m}");
    assert!(m.contains(&format!("version {missing}")), "{m}");
}

/// The answer to a put is lost, and its version is cleaned up before the landed check.
#[test]
fn a_lost_answer_whose_version_was_cleaned_up_is_unknown() {
    for own_commit in [false, true] {
        let env = Env::new();
        let s = env.snapshot();
        let dir = env.dir.clone();
        env.hooks
            .on_put("_delta_log/00000000000000000002.json", true, move || {
                std::fs::remove_file(log_file(&dir, 2)).unwrap();
                other_commit(&dir, 3);
            });
        let result = env.commit_with(&s, append(), on_path(own_commit));
        assert_unknown(result, 2);
        assert_eq!(env.latest(), 3, "nothing was sent again");
        assert!(!log_file(&env.dir, 2).exists(), "own: {own_commit}");
    }
}

/// This write's commit past a removed version is still found.
#[test]
fn the_own_commit_is_found_past_a_removed_version() {
    for own_commit in [false, true] {
        let env = Env::new();
        let s = env.snapshot();
        let dir = env.dir.clone();
        env.hooks
            .on_put("_delta_log/00000000000000000002.json", true, move || {
                std::fs::rename(log_file(&dir, 2), log_file(&dir, 3)).unwrap();
            });
        let c = env.commit_with(&s, append(), on_path(own_commit)).unwrap();
        assert_eq!((c.version, c.found_by_landed_check), (3, true));
        assert_eq!(env.latest(), 3);
        assert!(!log_file(&env.dir, 2).exists(), "own: {own_commit}");
    }
}

/// The first put fails and writes nothing, then another writer takes the version. Log cleanup
/// removes that commit right after the look before the resend: a put would now succeed below the
/// table's head, so nothing may be sent.
#[test]
fn a_version_removed_after_the_look_is_not_written_again() {
    const SECOND: &str = "_delta_log/00000000000000000002.json";
    let env = Env::new();
    let s = env.snapshot();
    env.hooks.on_put(SECOND, false, || {});
    let dir = env.dir.clone();
    env.hooks
        .on_missing_head(SECOND, move || other_commit(&dir, 2));
    let dir = env.dir.clone();
    env.hooks.on_found_head(SECOND, move || {
        other_commit(&dir, 3);
        std::fs::remove_file(log_file(&dir, 2)).unwrap();
    });
    assert_unknown(env.commit_with(&s, append(), on_path(true)), 2);
    assert!(!log_file(&env.dir, 2).exists(), "written below the head");
    assert_eq!(env.latest(), 3);
}

/// A lost race with a removed version among the winners: an append is not sent again, since the
/// removed commit may have been its own.
#[test]
fn a_removed_winner_makes_an_append_unknown() {
    let env = Env::new();
    let s = env.snapshot();
    other_commit(&env.dir, 2);
    let dir = env.dir.clone();
    env.hooks
        .on_missing_head("_delta_log/00000000000000000003.json", move || {
            other_commit(&dir, 4);
        });
    assert_unknown(env.commit(&s, append()), 3);
    assert_eq!(env.latest(), 4, "nothing was sent again");
}

/// The same when a readable winner is another run's commit: the writer refusal would say that
/// nothing was committed, and the removed commit may have been this write's own.
#[test]
fn a_removed_winner_beside_another_runs_commit_is_unknown() {
    let env = Env::new();
    let s = env.snapshot();
    env.commit(&s, written_by("o", 1, SinkLineage::new(run(8, 1))))
        .unwrap();
    let dir = env.dir.clone();
    env.hooks
        .on_missing_head("_delta_log/00000000000000000003.json", move || {
            other_commit(&dir, 4);
        });
    let mine = written_by("w", 2, SinkLineage::new(run(7, 1)));
    assert_unknown(env.commit(&s, mine), 3);
    assert_eq!(env.latest(), 4, "nothing was sent again");
}

/// The same for a replace, which calls `replace_lost` itself.
#[test]
fn a_removed_winner_makes_a_replace_unknown() {
    let env = Env::new();
    let s = env.snapshot();
    other_commit(&env.dir, 2);
    other_commit(&env.dir, 4);
    let error = env
        .rt
        .block_on(
            env.engine
                .delta_blocking(move |e| crate::commit::replace_lost(e, &s, "t", "w", &[], 2)),
        )
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivDeltaCommitStateUnknown,
        "{error}"
    );
}

/// A version written between its read and the listing is a winner like any other, not a gap.
#[test]
fn a_version_written_before_the_listing_is_not_a_gap() {
    let env = Env::new();
    let s = env.snapshot();
    other_commit(&env.dir, 2);
    let dir = env.dir.clone();
    env.hooks
        .on_missing_head("_delta_log/00000000000000000003.json", move || {
            other_commit(&dir, 3);
            other_commit(&dir, 4);
        });
    let c = env.commit(&s, append()).unwrap();
    assert_eq!((c.version, c.attempts), (5, 2));
}

/// A base whose next version is already cleaned up: a put there would succeed below the head and
/// never be read, so nothing is written.
#[test]
fn a_base_older_than_the_log_is_refused_before_the_first_put() {
    let env = Env::new();
    let s = env.snapshot();
    for v in 0..=1 {
        std::fs::remove_file(log_file(&env.dir, v)).unwrap();
    }
    other_commit(&env.dir, 3);
    let (c, m) = class(env.commit(&s, append()));
    assert_eq!(c, ErrorClass::DeltaLogFileNotFound, "{m}");
    assert!(!log_file(&env.dir, 2).exists());
    assert_eq!(env.latest(), 3);
}

/// A base whose own commit file is gone, with nothing committed after it, is still written on.
#[test]
fn a_base_known_only_from_a_checkpoint_is_written_on() {
    let env = Env::new();
    let s = env.snapshot();
    std::fs::remove_file(log_file(&env.dir, 1)).unwrap();
    assert_eq!(env.commit(&s, append()).unwrap().version, 2);
}
