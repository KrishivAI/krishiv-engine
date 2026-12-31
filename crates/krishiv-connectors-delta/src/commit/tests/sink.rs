// SPDX-License-Identifier: Apache-2.0
//! A streaming sink's commit ([`SinkTxn`], design `0.4-M3-lake-mvs.md` §3.2): its `txn` and
//! tags, and the sink's conflict rule (own commits and compactions pass, a foreign data change
//! conflicts, the same group already committed is deduplicated).

use std::collections::BTreeMap;

use krishiv_exec::mv_table::{
    MvCommit, SINK_FENCE, SINK_WRITER, SinkFence, SinkLineage, SinkMark, SinkWriter,
};

use super::*;
use crate::commit::fence::FenceTxn;
use crate::commit::writer::WriterTxn;

mod history;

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
        writer: None,
        fence: None,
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
    sink_commit_records(false, None);
}

/// The own path writes the flag as delta-spark's sink does (`own-commit/OWN-COMMIT-blind.json`);
/// the conflict checker still treats the commit as one that read the table.
#[test]
fn an_own_sink_commit_records_its_txn_and_tags_and_is_blind_as_sparks() {
    sink_commit_records(true, Some(true));
}

fn sink_commit_records(own_commit: bool, blind: Option<bool>) {
    let env = Env::new();
    let sink = sink_commit("w", "a.parquet", 3);
    let done = env
        .commit_with(&env.snapshot(), sink, on_path(own_commit))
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
    let written = info.get("isBlindAppend").and_then(Value::as_bool);
    assert_eq!(written, blind, "{info}");
}

#[test]
fn a_foreign_append_after_the_sinks_read_conflicts() {
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(s.version() + 1, &other_append("o.parquet", "y"));
    let (c, m) = class(env.commit(&s, sink_commit("w", "a.parquet", 1)));
    assert_eq!(c, ErrorClass::DeltaConcurrentAppendWithPartitionHint, "{m}");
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
    let (c, m) = class(env.commit(&s, overwrite));
    assert_eq!(c, ErrorClass::DeltaConcurrentAppendWithPartitionHint, "{m}");
}

fn run(incarnation: u64, generation: u32) -> SinkWriter {
    SinkWriter::new(None, incarnation, generation).unwrap()
}

/// `sink_commit` by the writer `lineage` names.
fn written_by(write_id: &str, epoch: i64, lineage: SinkLineage) -> StagedCommit {
    let mut c = sink_commit(write_id, &format!("{write_id}.parquet"), epoch);
    let mark = SinkMark::from_delta_app_id(APP).unwrap();
    let of = MvCommit::new(mark, 1, BTreeMap::new()).with_writer(lineage);
    let sink = c.sink.as_mut().unwrap();
    sink.writer = WriterTxn::of(&of);
    sink.tags.extend(sink.writer.as_ref().map(WriterTxn::tag));
    c
}

#[test]
fn a_sink_commit_records_its_writer() {
    let env = Env::new();
    let writer = run(7, 2);
    let done = env
        .commit(
            &env.snapshot(),
            written_by("w", 3, SinkLineage::new(writer.clone())),
        )
        .unwrap();
    let log = env.log(done.version);
    let app = format!("{APP}/writer");
    assert!(
        log.iter()
            .any(|a| a["txn"]["appId"] == app.as_str()
                && a["txn"]["version"] == writer.delta_stamp()),
        "{log:?}"
    );
    let info = log.iter().find_map(|a| a.get("commitInfo")).unwrap();
    assert_eq!(info["tags"][SINK_WRITER], writer.to_text());
}

#[test]
fn another_runs_commit_is_refused_whatever_its_epoch() {
    // The other run's epoch below, at and above this commit's.
    for theirs in [1, 2, 3] {
        let env = Env::new();
        let s = env.snapshot();
        env.commit(&s, written_by("o", theirs, SinkLineage::new(run(8, 1))))
            .unwrap();
        let latest = env.latest();
        // A winner of the stale snapshot, then the fresh snapshot's `txn`.
        for from in [s, env.snapshot()] {
            let mine = written_by("w", 2, SinkLineage::new(run(7, 1)));
            let (c, m) = class(env.commit(&from, mine));
            assert_eq!(c, ErrorClass::KrishivSinkWriterConflict, "{theirs}: {m}");
        }
        assert_eq!(env.latest(), latest, "nothing was committed");
    }
}

#[test]
fn the_lineages_commits_and_commits_without_a_writer_pass() {
    let env = Env::new();
    let s = env.snapshot();
    let written = |commit: StagedCommit, epoch: i64, writer: Option<SinkWriter>| {
        let done = env.commit(&s, commit).unwrap();
        assert!(!done.deduplicated, "epoch {epoch}");
        let log = env.log(done.version);
        let txn = |app: &str, version: i64| {
            log.iter()
                .any(|a| a["txn"]["appId"] == app && a["txn"]["version"] == version)
        };
        assert!(txn(APP, epoch), "{log:?}");
        if let Some(writer) = writer {
            assert!(
                txn(&format!("{APP}/writer"), writer.delta_stamp()),
                "{log:?}"
            );
            let info = log.iter().find_map(|a| a.get("commitInfo")).unwrap();
            assert_eq!(info["tags"][SINK_WRITER], writer.to_text());
        }
    };
    written(sink_commit("w0", "w0.parquet", 1), 1, None);
    let w1 = written_by("w1", 2, SinkLineage::new(run(7, 1)));
    written(w1, 2, Some(run(7, 1)));
    // The next generation of the same run, also from the stale snapshot.
    let w2 = written_by("w2", 3, SinkLineage::new(run(7, 2)));
    written(w2, 3, Some(run(7, 2)));
    // A run restored from it.
    let restored = SinkLineage::new(run(9, 1)).with_ancestor(run(7, 2));
    let done = env
        .commit(&env.snapshot(), written_by("w3", 4, restored.clone()))
        .unwrap();
    assert!(!done.deduplicated);
    // The same group again is still a duplicate.
    let again = env
        .commit(&env.snapshot(), written_by("w4", 4, restored))
        .unwrap();
    assert!(again.deduplicated);
    // The run it was restored from is now the stale one.
    let old = written_by("w5", 5, SinkLineage::new(run(7, 2)));
    let (c, m) = class(env.commit(&env.snapshot(), old));
    assert_eq!(c, ErrorClass::KrishivSinkWriterConflict, "{m}");
}

/// The query a full refresh of [`APP`]'s started.
const REFRESHED: &str = "00000000-0000-0000-0000-000000000002/mv";

/// The fence of the sink `app` in pipeline `pipe`.
fn fence(app: &str, token: Option<u64>, generation: u64) -> SinkFence {
    let mark = SinkMark::from_delta_app_id(app).unwrap();
    SinkFence::new(mark, Some("pipe"), token, generation).unwrap()
}

/// `sink_commit` of the sink `app` under `fence`.
fn fenced_by(write_id: &str, app: &str, epoch: i64, fence: SinkFence) -> StagedCommit {
    let mut c = sink_commit(write_id, &format!("{write_id}.parquet"), epoch);
    let mark = SinkMark::from_delta_app_id(app).unwrap();
    let of = MvCommit::new(mark, 1, BTreeMap::new()).with_fence(fence);
    let sink = c.sink.as_mut().unwrap();
    app.clone_into(&mut sink.app_id);
    sink.fence = FenceTxn::of(&of).unwrap();
    sink.tags.extend(sink.fence.as_ref().map(FenceTxn::tag));
    c
}

#[test]
fn a_sink_commit_records_its_token_and_generation() {
    let env = Env::new();
    let f = fence(APP, Some(5), 2);
    let done = env
        .commit(&env.snapshot(), fenced_by("w", APP, 3, f.clone()))
        .unwrap();
    let log = env.log(done.version);
    for (app, version) in [
        (f.delta_token_app_id(), 5),
        (f.delta_generation_app_id(), 2),
    ] {
        assert!(
            log.iter()
                .any(|a| a["txn"]["appId"] == app.as_str() && a["txn"]["version"] == version),
            "{app}: {log:?}"
        );
    }
    let info = log.iter().find_map(|a| a.get("commitInfo")).unwrap();
    assert_eq!(info["tags"][SINK_FENCE], f.to_tag());
}

#[test]
fn a_fenced_writer_is_refused_whatever_its_epoch() {
    let cases = [
        (
            APP,
            Some(4),
            9,
            ErrorClass::KrishivSinkWriterFencedLowerToken,
        ),
        (
            APP,
            None,
            9,
            ErrorClass::KrishivSinkWriterFencedTokenRequired,
        ),
        (APP, Some(5), 1, ErrorClass::KrishivSinkWriterFencedReplaced),
        // The query from before a full refresh: only the shared scope tells it.
        (
            REFRESHED,
            Some(4),
            9,
            ErrorClass::KrishivSinkWriterFencedLowerToken,
        ),
    ];
    for (app, token, generation, reason) in cases {
        for epoch in [1, 2, 3] {
            let env = Env::new();
            let s = env.snapshot();
            env.commit(&s, fenced_by("o", APP, 2, fence(APP, Some(5), 2)))
                .unwrap();
            let latest = env.latest();
            // A winner of the stale snapshot, then the fresh snapshot's `txn`s.
            for from in [s, env.snapshot()] {
                let mine = fenced_by("w", app, epoch, fence(app, token, generation));
                let (c, m) = class(env.commit(&from, mine));
                assert_eq!(c, reason, "{m}");
            }
            assert_eq!(env.latest(), latest, "nothing was committed");
        }
    }
}

#[test]
fn a_higher_token_passes_and_fences_the_writer_before_it() {
    let env = Env::new();
    let commit =
        |id: &str, app: &str, epoch, f| env.commit(&env.snapshot(), fenced_by(id, app, epoch, f));
    // A table no fenced writer has written, then a token over none.
    // The next generation; a new token starts its generations again.
    for (id, epoch, token, generation) in [
        ("w0", 1, None, 1),
        ("w1", 2, Some(5), 1),
        ("w2", 3, Some(5), 2),
        ("w3", 4, Some(6), 1),
    ] {
        let f = fence(APP, token, generation);
        let done = commit(id, APP, epoch, f.clone()).unwrap();
        assert!(!done.deduplicated, "{id}");
        let log = env.log(done.version);
        let stored = |app: &str| {
            let mut txns = log.iter().map(|a| &a["txn"]);
            txns.find(|t| t["appId"] == app)
                .and_then(|t| t["version"].as_u64())
        };
        assert_eq!(stored(&f.delta_token_app_id()), token, "{id}");
        assert_eq!(
            stored(&f.delta_generation_app_id()),
            Some(generation),
            "{id}"
        );
    }
    // The same group again is still a duplicate.
    let again = commit("w4", APP, 4, fence(APP, Some(6), 1)).unwrap();
    assert!(again.deduplicated);
    // A full refresh: another query id, its epochs from 1.
    let done = commit("w5", REFRESHED, 1, fence(REFRESHED, Some(7), 1)).unwrap();
    assert!(!done.deduplicated);
    let latest = env.latest();
    let (c, m) = class(commit("w6", APP, 5, fence(APP, Some(6), 9)));
    assert_eq!(c, ErrorClass::KrishivSinkWriterFencedLowerToken, "{m}");
    assert_eq!(env.latest(), latest);
}

#[test]
fn a_stored_token_that_is_no_token_refuses_the_commit() {
    let env = Env::new();
    let f = fence(APP, Some(5), 1);
    let txn = serde_json::json!({"txn": {"appId": f.delta_token_app_id(), "version": -1}});
    env.write_commit(env.latest() + 1, &[txn]);
    let (c, m) = class(env.commit(&env.snapshot(), fenced_by("w", APP, 1, f)));
    assert_eq!(c, ErrorClass::KrishivSinkWriterFencedUnreadable, "{m}");
}
