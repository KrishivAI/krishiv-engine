// SPDX-License-Identifier: Apache-2.0
//! A sink's table put back to an earlier version (`mv/restore.rs`): the rows, the token and the
//! mark move in one commit, and neither an older run nor the restarted one loses or doubles rows.

use std::sync::atomic::{AtomicBool, Ordering};

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    MvCommit, MvSink, SinkCommit, SinkFence, commit_append, commit_delta,
};

use super::delta_apply::keyed;
use super::sink::{batch, committed, group};
use super::*;

/// The commit of `epoch` by the run holding `token` in pipeline `pipe`.
fn by(token: u64, epoch: u64) -> MvCommit {
    group(epoch).with_fence(SinkFence::new(own(), Some("pipe"), Some(token), 1).unwrap())
}

fn rows(keys: std::ops::Range<i64>) -> Vec<(i64, i64)> {
    keys.map(|k| (k, k * 10)).collect()
}

impl Env {
    fn write(
        &self,
        commit: &MvCommit,
        base: u64,
        keys: &[i64],
    ) -> Result<TableVersion, KrishivError> {
        let sink = self.sink();
        self.rt
            .block_on(sink.append(commit, TABLE_ID, v(base), vec![batch(keys)]))
    }

    /// Epochs 1 to `n` by the run of token 5, two rows each; the version after each.
    fn epochs(&self, n: i64) -> Vec<u64> {
        (1..=n)
            .map(|e| {
                let commit = by(5, e.unsigned_abs());
                self.write(&commit, self.head(), &[2 * e - 2, 2 * e - 1])
                    .unwrap();
                self.head()
            })
            .collect()
    }

    fn restore(&self, commit: &MvCommit, to: u64) -> Result<SinkCommit, KrishivError> {
        let sink = self.sink();
        self.rt.block_on(sink.restore(commit, TABLE_ID, &v(to)))
    }

    /// The actions named `kind` of the commit at `version`.
    fn of_kind(&self, version: u64, kind: &str) -> Vec<Value> {
        self.actions(version)
            .iter()
            .filter_map(|a| a.get(kind).cloned())
            .collect()
    }

    /// `restore` is refused, names `why` and commits nothing.
    fn assert_refused(&self, commit: &MvCommit, to: u64, why: &str) {
        let head = self.head();
        let err = self.restore(commit, to).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{err}"
        );
        assert!(err.to_string().contains(why), "{err}");
        assert_eq!(self.head(), head, "nothing is committed");
    }
}

fn assert_lower_token(r: Result<TableVersion, KrishivError>) {
    let err = r.unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivSinkWriterFencedLowerToken,
        "{err}"
    );
}

#[test]
fn a_restore_undoes_later_epochs_and_the_restarted_run_writes_them_again() {
    let env = Env::stream();
    let at = env.epochs(4);
    assert_eq!(env.kv(), rows(0..8));

    let start = by(6, 2);
    let done = committed(&env.restore(&start, at[1]).unwrap());
    assert_eq!(done, at[3] + 1, "one commit");
    assert_eq!(env.kv(), rows(0..4));
    assert_eq!(env.of_kind(done, "remove").len(), 2);
    assert_eq!(env.of_kind(done, "add").len(), 0);
    assert_eq!(env.of_kind(done, "commitInfo")[0]["operation"], "RESTORE");
    let txns = env.of_kind(done, "txn");
    let version_of = |app: &str| {
        (txns.iter().find(|t| t["appId"] == app)).map(|t| t["version"].as_i64().unwrap())
    };
    assert_eq!(
        version_of(&own().delta_app_id()),
        Some(2),
        "the mark went down"
    );
    let token = start.fence().unwrap().delta_token_app_id();
    assert_eq!(version_of(&token), Some(6));

    // The old run's late commit.
    assert_lower_token(env.write(&by(5, 5), env.head(), &[8, 9]));

    // The restarted run writes epoch 3 again, and a replay of it is a no-op.
    let sink = env.sink();
    let third = |head| {
        let rows = vec![batch(&[4, 5])];
        env.rt
            .block_on(commit_append(&sink, &by(6, 3), v(head), TABLE_ID, rows))
            .unwrap()
    };
    committed(&third(env.head()));
    let replay = third(env.head());
    assert!(matches!(replay, SinkCommit::NoOp { .. }), "{replay:?}");
    env.write(&by(6, 4), env.head(), &[6, 7]).unwrap();
    assert_eq!(env.kv(), rows(0..8));
}

#[test]
fn a_table_still_at_the_version_gets_the_restore_commit_too() {
    let env = Env::stream();
    let at = env.epochs(1);
    let done = committed(&env.restore(&by(6, 1), at[0]).unwrap());
    assert_eq!(done, at[0] + 1);
    assert_eq!(env.kv(), rows(0..2));
    assert_lower_token(env.write(&by(5, 2), done, &[2, 3]));
}

/// The old run planned on a base the restore then replaced.
#[test]
fn a_commit_in_flight_during_the_restore_is_refused() {
    for later in [0, 2] {
        let env = Env::stream();
        let at = env.epochs(1 + later);
        let base = env.head();
        committed(&env.restore(&by(6, 1), at[0]).unwrap());
        assert_lower_token(env.write(&by(5, 9), base, &[20, 21]));
        assert_eq!(env.kv(), rows(0..2));
    }
}

/// The other order: a commit lands between the restore's plan and its commit, and is undone.
#[test]
fn a_commit_landing_during_the_restore_is_undone() {
    let env = Env::stream();
    let at = env.epochs(1);
    let head = env.head();
    let (log, app) = (env.log.clone(), own().delta_app_id());
    let root = Url::from_directory_path(env.log.parent().unwrap()).unwrap();
    let fired = Arc::new(AtomicBool::new(false));
    let once = Arc::clone(&fired);
    crate::mv::test_hooks::set_before_commit(
        &root,
        Arc::new(move || {
            if once.swap(true, Ordering::SeqCst) {
                return;
            }
            let late = [
                info("WRITE", &json!({})),
                json!({"txn": {"appId": app, "version": 2}}),
                add("late.parquet", true),
            ];
            let text: String = late.iter().map(|a| format!("{a}\n")).collect();
            std::fs::write(log.join(format!("{:020}.json", head + 1)), text).unwrap();
        }),
    );
    let done = committed(&env.restore(&by(6, 1), at[0]).unwrap());
    assert!(fired.load(Ordering::SeqCst));
    assert_eq!(done, head + 2, "the late commit took head + 1");
    assert_eq!(env.of_kind(done, "remove")[0]["path"], "late.parquet");
    assert_eq!(env.kv(), rows(0..2));
    // Its epoch is written again.
    env.write(&by(6, 2), done, &[2, 3]).unwrap();
    assert_eq!(env.kv(), rows(0..4));
}

#[test]
fn a_repeated_restore_is_a_no_op_until_a_newer_start() {
    let env = Env::stream();
    let at = env.epochs(3);
    let done = committed(&env.restore(&by(6, 1), at[0]).unwrap());
    env.write(&by(6, 2), done, &[2, 3]).unwrap();
    // The epochs written after the restore stay.
    match env.restore(&by(6, 1), at[0]).unwrap() {
        SinkCommit::NoOp { version } => assert_eq!(version, v(done)),
        other => panic!("{other:?}"),
    }
    assert_eq!(env.kv(), rows(0..4));
    committed(&env.restore(&by(7, 1), at[0]).unwrap());
    assert_eq!(env.kv(), rows(0..2));
    // The replaced start does not learn that its restore was done.
    let err = env.restore(&by(6, 1), at[0]).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivSinkWriterFencedLowerToken,
        "{err}"
    );
}

#[test]
fn a_file_comes_back_with_the_deletion_vector_it_had() {
    let env = Env::stream();
    env.write(&by(5, 1), env.head(), &[0, 1, 2, 3]).unwrap();
    let whole = env.head();
    let sink = env.sink();
    let mut at = Vec::new();
    for (epoch, k) in [(2, 0), (3, 1)] {
        let gone = keyed(&[(k, k * 10, -1)]);
        let done = env
            .rt
            .block_on(commit_delta(
                &sink,
                &by(5, epoch),
                v(env.head()),
                TABLE_ID,
                &gone,
            ))
            .unwrap();
        at.push(committed(&done));
    }
    assert_eq!(env.kv(), rows(2..4));

    let done = committed(&env.restore(&by(6, 2), at[0]).unwrap());
    assert_eq!(env.kv(), rows(1..4), "the first vector, not the second");
    let (adds, removes) = (env.of_kind(done, "add"), env.of_kind(done, "remove"));
    assert_eq!((adds.len(), removes.len()), (1, 1));
    assert_eq!(adds[0]["path"], removes[0]["path"]);
    assert_ne!(adds[0]["deletionVector"], removes[0]["deletionVector"]);
    let first = env.of_kind(at[0], "add").remove(0);
    for field in ["deletionVector", "size", "modificationTime"] {
        assert_eq!(adds[0][field], first[field], "{field}");
    }
    let stats = |a: &Value| serde_json::from_str::<Value>(a["stats"].as_str().unwrap()).unwrap();
    assert_eq!(stats(&adds[0]), stats(&first));

    committed(&env.restore(&by(7, 1), whole).unwrap());
    assert_eq!(env.kv(), rows(0..4), "no vector");
}

#[test]
fn a_changed_schema_is_put_back() {
    let mut env = Env::stream();
    let at = env.epochs(1);
    env.sync();
    let fields = json!([field("k", true), field("v", true), field("w", true)]);
    env.alter(&fields, &[], &stream_config());
    let done = committed(&env.restore(&by(6, 1), at[0]).unwrap());
    let metadata = env.of_kind(done, "metaData").remove(0);
    let schema: Value = serde_json::from_str(metadata["schemaString"].as_str().unwrap()).unwrap();
    assert_eq!(schema["fields"], base_fields());
    assert_eq!(metadata["id"], TABLE_ID);
    assert_eq!(metadata["configuration"], stream_config());
    env.write(&by(6, 2), done, &[2, 3]).unwrap();
    assert_eq!(env.kv(), rows(0..4));
}

#[test]
fn a_restore_that_cannot_be_right_is_refused() {
    let mut env = Env::stream();
    let at = env.epochs(2);
    env.assert_refused(&group(1), at[0], "without a writer token");
    env.assert_refused(&by(6, 1), at[1], "holds epoch 2");

    // Another table under the name.
    let sink = env.sink();
    let other = env
        .rt
        .block_on(sink.restore(&by(6, 1), "another-id", &v(at[0])))
        .unwrap();
    assert!(
        matches!(
            other,
            SinkCommit::NotClean(TableCheck::MetadataChanged {
                change: MetadataChange::TableReplaced,
                ..
            })
        ),
        "{other:?}"
    );

    // A file the version held, removed and then deleted by a VACUUM.
    let path = env.of_kind(at[0], "add")[0]["path"]
        .as_str()
        .unwrap()
        .to_owned();
    env.sync();
    env.commit(&[info("DELETE", &json!({})), remove(&path, true)]);
    std::fs::remove_file(env.log.parent().unwrap().join(&path)).unwrap();
    env.assert_refused(&by(6, 1), at[0], "was deleted");

    for (key, why) in [
        ("delta.appendOnly", "append-only"),
        ("delta.enableChangeDataFeed", "change data feed"),
    ] {
        let mut config = stream_config();
        config[key] = json!("true");
        env.alter(&base_fields(), &[], &config);
        env.assert_refused(&by(6, 1), at[0], why);
    }

    // CHECK constraints: on the table now every write is refused; dropped since, the restore is.
    let mut config = stream_config();
    config["delta.constraints.c"] = json!("true");
    env.alter(&base_fields(), &[], &config);
    let constrained = env.head();
    let err = env.restore(&by(6, 1), at[0]).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::DeltaUnsupportedFeaturesForWrite,
        "{err}"
    );
    assert_eq!(env.head(), constrained, "nothing is committed");
    env.alter(&base_fields(), &[], &stream_config());
    env.assert_refused(&by(6, 2), constrained, "CHECK constraints");
}

/// A reader skips an expired `txn`, so a table that lets them expire, now or at the version, could
/// hide an earlier restore or a later epoch.
#[test]
fn a_restore_is_refused_when_the_marks_can_expire() {
    const RETENTION: &str = "delta.setTransactionRetentionDuration";
    let mut env = Env::stream();
    let at = env.epochs(2);
    let config = with(&stream_config(), RETENTION, "interval 1 hours");
    env.sync();
    let expiring = env.alter(&base_fields(), &[], &config);
    env.assert_refused(&by(6, 1), at[0], RETENTION);

    // Unset since: only a version that had it is refused.
    env.alter(&base_fields(), &[], &stream_config());
    env.assert_refused(&by(6, 2), expiring, RETENTION);
    committed(&env.restore(&by(6, 1), at[0]).unwrap());
    assert_eq!(env.kv(), rows(0..2));
}

impl Env {
    /// A checkpoint of the head.
    fn checkpoint(&self) {
        let sink = self.sink();
        self.rt.block_on(async {
            let head = sink.latest().await.unwrap();
            let made = sink
                .engine
                .delta_blocking(move |e| head.checkpoint(e, None).map(|_| ()))
                .await;
            made.unwrap().unwrap();
        });
    }

    /// Makes a checkpoint without the `txn`s so far: every one is expired while it is made.
    fn checkpoint_without_txns(&mut self) -> u64 {
        const RETENTION: &str = "delta.setTransactionRetentionDuration";
        self.sync();
        let config = with(&stream_config(), RETENTION, "interval 0 seconds");
        self.alter(&base_fields(), &[], &config);
        self.checkpoint();
        self.alter(&base_fields(), &[], &stream_config())
    }
}

/// The property is gone again, but the checkpoint made under it forgot the restore.
#[test]
fn a_repeated_restore_is_found_after_its_txn_expired() {
    let mut env = Env::stream();
    let at = env.epochs(3);
    let done = committed(&env.restore(&by(6, 1), at[0]).unwrap());
    env.write(&by(6, 2), done, &[2, 3]).unwrap();
    env.checkpoint_without_txns();
    match env.restore(&by(6, 1), at[0]).unwrap() {
        SinkCommit::NoOp { version } => assert_eq!(version, v(done)),
        other => panic!("{other:?}"),
    }
    assert_eq!(env.kv(), rows(0..4));

    std::fs::remove_file(env.log.join(format!("{done:020}.json"))).unwrap();
    env.assert_refused(&by(6, 1), at[0], "the commit file of version");
}

/// The version's checkpoint forgot the epochs it holds; its commit files did not.
#[test]
fn a_later_epoch_at_the_version_is_found_after_its_txn_expired() {
    let mut env = Env::stream();
    let at = env.epochs(2);
    let to = env.checkpoint_without_txns();
    env.assert_refused(&by(6, 1), to, "holds epoch 2");
    committed(&env.restore(&by(6, 2), to).unwrap());
    assert_eq!(env.kv(), rows(0..4));

    std::fs::remove_file(env.log.join(format!("{:020}.json", at[1]))).unwrap();
    env.assert_refused(&by(7, 1), to, "the commit file of version");
}

/// The same checkpoint forgot the newer run's token: the older start must not undo its rows.
#[test]
fn a_newer_run_is_found_after_its_token_expired() {
    let mut env = Env::stream();
    let at = env.epochs(3);
    let done = committed(&env.restore(&by(7, 2), at[1]).unwrap());
    env.write(&by(7, 3), done, &[4, 5]).unwrap();
    env.checkpoint_without_txns();
    let head = env.head();
    let refused = || {
        let err = env.restore(&by(6, 1), at[0]).unwrap_err();
        assert_eq!(env.head(), head, "nothing is committed");
        err
    };
    let err = refused();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivSinkWriterFencedLowerToken,
        "{err}"
    );
    assert_eq!(env.kv(), rows(0..6));

    // Gone with the files: then it is not proven that no newer run wrote.
    for version in [done, done + 1] {
        std::fs::remove_file(env.log.join(format!("{version:020}.json"))).unwrap();
    }
    let err = refused();
    assert!(
        err.to_string().contains("the commit file of version"),
        "{err}"
    );

    // A later start takes the table over as before.
    let mut env = Env::stream();
    let at = env.epochs(3);
    committed(&env.restore(&by(7, 2), at[1]).unwrap());
    env.checkpoint_without_txns();
    committed(&env.restore(&by(8, 1), at[0]).unwrap());
    assert_eq!(env.kv(), rows(0..2));
}

/// An older run wrote after the checkpoint forgot the newer one's token, so the newest token is not
/// the highest: the run between them must not undo the newer one's rows.
#[test]
fn a_newer_run_is_found_below_an_older_runs_later_commit() {
    let mut env = Env::stream();
    let at = env.epochs(2);
    env.write(&by(7, 3), env.head(), &[4, 5]).unwrap();
    env.checkpoint_without_txns();
    env.write(&by(5, 4), env.head(), &[6, 7]).unwrap();
    let head = env.head();
    let err = env.restore(&by(6, 1), at[0]).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivSinkWriterFencedLowerToken,
        "{err}"
    );
    assert_eq!(env.head(), head, "nothing is committed");
    committed(&env.restore(&by(8, 1), at[0]).unwrap());
    assert_eq!(env.kv(), rows(0..2));
}
