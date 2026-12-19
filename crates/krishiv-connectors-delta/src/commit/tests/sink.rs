// SPDX-License-Identifier: Apache-2.0
//! A streaming sink's commit ([`SinkTxn`], design `0.4-M3-lake-mvs.md` §3.2): its `txn` and
//! tags, and the sink's conflict rule (own commits and compactions pass, a foreign data change
//! conflicts, the same group already committed is deduplicated).

use super::*;

const APP: &str = "00000000-0000-0000-0000-000000000001/mv";

fn sink_commit(write_id: &str, file: &str, epoch: i64) -> StagedCommit {
    let mut c = staged(write_id, vec![add(file, Some("x"))], ReadSet::default());
    c.sink = Some(SinkTxn {
        app_id: APP.to_owned(),
        version: epoch,
        tags: vec![(
            "krishiv.mv.sourceVersions".to_owned(),
            r#"{"s":"4"}"#.to_owned(),
        )],
    });
    c
}

/// A compaction of `path`: its remove and the rewritten file's add, both `dataChange = false`.
fn compaction(removed: &str, added: &str) -> Vec<Value> {
    let pv = json!({"p": "x", "n": null, "d": null, "ts": null});
    vec![
        json!({"commitInfo": {"operation": "OPTIMIZE"}}),
        json!({"remove": {"path": removed, "partitionValues": pv, "dataChange": false}}),
        json!({"add": {"path": added, "partitionValues": pv, "size": 1,
            "modificationTime": 1, "dataChange": false}}),
    ]
}

#[test]
fn a_sink_commit_records_its_txn_and_tags_and_is_not_blind() {
    let env = Env::new();
    let done = env
        .commit(&env.snapshot(), sink_commit("w", "a.parquet", 3))
        .unwrap();
    assert!(!done.deduplicated);
    let log = env.log(done.version);
    assert!(
        log.iter()
            .any(|a| a["txn"]["appId"] == APP && a["txn"]["version"] == 3),
        "{log:?}"
    );
    let info = log.iter().find_map(|a| a.get("commitInfo")).unwrap();
    assert_eq!(info["tags"]["krishiv.writeId"], "w");
    assert_eq!(info["tags"]["krishiv.mv.sourceVersions"], r#"{"s":"4"}"#);
    assert_ne!(info.get("isBlindAppend"), Some(&json!(true)), "{info}");
}

#[test]
fn a_foreign_append_after_the_sinks_read_conflicts() {
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(s.version() + 1, &other_append("o.parquet", "y"));
    let (c, m) = class(env.commit(&s, sink_commit("w", "a.parquet", 1)));
    assert!(
        matches!(
            c,
            ErrorClass::DeltaConcurrentAppendWithPartitionHint
                | ErrorClass::DeltaConcurrentAppendWithoutHint
        ),
        "{c:?}: {m}"
    );
    assert_eq!(env.latest(), s.version() + 1, "nothing committed");
}

#[test]
fn a_foreign_delete_after_the_sinks_read_conflicts() {
    let env = Env::new();
    let s = env.snapshot();
    let pv = json!({"p": "x", "n": null, "d": null, "ts": null});
    env.write_commit(
        s.version() + 1,
        &[
            json!({"commitInfo": {"operation": "DELETE"}}),
            json!({"remove": {"path": "gone.parquet", "partitionValues": pv, "dataChange": true}}),
        ],
    );
    let (c, m) = class(env.commit(&s, sink_commit("w", "a.parquet", 1)));
    assert_eq!(c, ErrorClass::DeltaConcurrentDeleteReadWithoutHint, "{m}");
}

#[test]
fn a_compaction_after_the_sinks_read_is_rebased_over() {
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(s.version() + 1, &compaction("old.parquet", "new.parquet"));
    let done = env.commit(&s, sink_commit("w", "a.parquet", 1)).unwrap();
    assert_eq!((done.version, done.attempts), (s.version() + 2, 2));
}

#[test]
fn the_sinks_own_earlier_group_passes() {
    let env = Env::new();
    let s = env.snapshot();
    env.commit(&s, sink_commit("w1", "a.parquet", 1)).unwrap();
    let done = env.commit(&s, sink_commit("w2", "b.parquet", 2)).unwrap();
    assert!(!done.deduplicated);
    assert_eq!(done.version, s.version() + 2);
}

#[test]
fn the_same_group_already_committed_is_deduplicated() {
    let env = Env::new();
    let s = env.snapshot();
    env.commit(&s, sink_commit("w1", "a.parquet", 2)).unwrap();
    let latest = env.latest();
    // From the stale snapshot: a winner at the same epoch, before any conflict check.
    let stale = env.commit(&s, sink_commit("w2", "b.parquet", 2)).unwrap();
    assert!(stale.deduplicated);
    // From the fresh one: the snapshot's txn at a higher epoch.
    let older = env
        .commit(&env.snapshot(), sink_commit("w3", "c.parquet", 1))
        .unwrap();
    assert!(older.deduplicated);
    assert_eq!(env.latest(), latest, "no commit was made");
}

#[test]
fn a_foreign_sinks_txn_does_not_deduplicate() {
    let env = Env::new();
    let s = env.snapshot();
    let mut other = sink_commit("o", "o.parquet", 9);
    if let Some(t) = other.sink.as_mut() {
        t.app_id = "00000000-0000-0000-0000-000000000002/mv".to_owned();
    }
    env.commit(&s, other).unwrap();
    let (c, _) = class(env.commit(&s, sink_commit("w", "a.parquet", 1)));
    assert_eq!(c, ErrorClass::DeltaConcurrentAppendWithPartitionHint);
}

#[test]
fn the_sinks_own_earlier_group_conflicts_with_an_overwrite() {
    let env = Env::new();
    let s = env.snapshot();
    env.commit(&s, sink_commit("w1", "a.parquet", 1)).unwrap();
    let mut overwrite = sink_commit("w2", "b.parquet", 2);
    overwrite.read_set.whole_table = true;
    let err = env.commit(&s, overwrite).unwrap_err();
    assert!(err.to_string().contains("DELTA_CONCURRENT_APPEND"), "{err}");
}
