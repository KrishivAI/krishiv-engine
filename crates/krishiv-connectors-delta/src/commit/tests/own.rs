// SPDX-License-Identifier: Apache-2.0
//! The commit loop on Krishiv's own commit path (design note `0.4-delta-own-commit` §7): writer
//! 3 to 6 tables (P2), a gated feature in use (P3), a winner that changes the protocol or the
//! path (P4), writers of both paths at once (P5) and failed puts (P8).

use super::*;
use crate::commit::actions::TableActions;

/// The commit file of the first commit after the fixture's.
const SECOND: &str = "_delta_log/00000000000000000002.json";

/// The limits of `fast`, on the own path.
fn own() -> RetryLimits {
    on_path(true)
}

fn append(write_id: &str) -> StagedCommit {
    let file = format!("{write_id}.parquet");
    staged(write_id, vec![add(&file, Some("x"))], ReadSet::default())
}

/// A commit's actions that move the table to the legacy protocol (`reader`, `writer`).
fn upgrade(reader: i32, writer: i32) -> Vec<Value> {
    vec![
        json!({"commitInfo": {"operation": "UPGRADE PROTOCOL"}}),
        json!({"protocol": {"minReaderVersion": reader, "minWriterVersion": writer}}),
    ]
}

/// The table's own metaData action with a CHECK constraint added.
fn constrained() -> Value {
    let mut m = metadata_partitioned_by(&["p", "n", "d", "ts"]);
    m["metaData"]["configuration"]["delta.constraints.c"] = json!("id > 0");
    m
}

/// The versions whose commit file adds the file `path`.
fn landings(env: &Env, path: &str) -> Vec<u64> {
    (0..=env.latest())
        .filter(|v| env.log(*v).iter().any(|a| a["add"]["path"] == path))
        .collect()
}

/// The commitInfo of version `v`.
fn info(env: &Env, v: u64) -> Value {
    env.log(v)[0]["commitInfo"].clone()
}

/// P2: legacy writers 3 to 6 take an append and an overwrite with the flag off, and the kernel
/// reads both back.
#[test]
fn legacy_writers_take_an_append_and_an_overwrite() {
    for (reader, writer) in [(1, 3), (1, 4), (2, 5), (2, 6)] {
        let env = Env::new();
        env.write_commit(2, &upgrade(reader, writer));
        let c = env.commit(&env.snapshot(), append("a")).unwrap();
        assert_eq!((c.version, c.attempts), (3, 1), "writer {writer}");

        let s = env.snapshot();
        let mut over = staged("o", vec![add("o.parquet", Some("a b"))], whole_table());
        over.removes = vec![env.removes(&s, "p=a%20b/")];
        let c = env.commit(&s, over).unwrap();
        assert_eq!((c.version, c.attempts), (4, 1), "writer {writer}");
        assert_eq!(info(&env, 4)["isBlindAppend"], false, "writer {writer}");
        let removed = env.log(4);
        assert_eq!(
            removed.iter().filter(|a| a.get("remove").is_some()).count(),
            1,
            "writer {writer}"
        );

        let s = env.snapshot();
        assert_eq!(s.version(), 4);
        env.removes(&s, "a.parquet");
        env.removes(&s, "o.parquet");
    }
}

/// `0.4-push-ingest` §4 on this path: the mark moves in the commit that adds the rows, and a writer
/// that expects an older offset commits nothing, on a snapshot that shows the move and on one that
/// loses the race.
#[test]
fn a_legacy_writers_ingest_mark_moves_and_fences() {
    let env = Env::new();
    env.write_commit(2, &upgrade(2, 5));
    let s = env.snapshot();
    let first = env.commit(&s, marked("w1", None, 10, "a.parquet")).unwrap();
    let next = env
        .commit(&env.snapshot(), marked("w2", Some(10), 25, "b.parquet"))
        .unwrap();
    for (version, offset) in [(first.version, 10), (next.version, 25)] {
        assert!(
            env.log(version)
                .iter()
                .any(|a| a["txn"]["appId"] == "krishiv.ingest/orders-1"
                    && a["txn"]["version"] == offset),
            "{offset}"
        );
    }
    for (snapshot, id) in [(env.snapshot(), "w3"), (s, "w4")] {
        let (c, m) = class(env.commit(&snapshot, marked(id, None, 5, "c.parquet")));
        assert_eq!(c, ErrorClass::KrishivIngestFenced, "{m}");
        assert_eq!(env.latest(), next.version, "no commit was made");
    }
}

/// A table whose transactions expire takes no ingest mark, on either path: neither of a new stream
/// nor of one that has written, since a checkpoint may drop the mark and keep the rows.
#[test]
fn a_table_whose_marks_expire_takes_no_ingest_stream() {
    let env = Env::new();
    env.commit(&env.snapshot(), marked("w1", None, 10, "a.parquet"))
        .unwrap();
    let latest = env.latest() + 1;
    let mut m = metadata_partitioned_by(&["p", "n", "d", "ts"]);
    m["metaData"]["configuration"]["delta.setTransactionRetentionDuration"] =
        json!("interval 7 days");
    env.write_commit(
        latest,
        &[json!({"commitInfo": {"operation": "SET TBLPROPERTIES"}}), m],
    );
    let s = env.snapshot();
    for limits in [fast(), own()] {
        for expected in [None, Some(10)] {
            let staged = marked("w2", expected, 25, "b.parquet");
            let (c, text) = class(env.commit_with(&s, staged, limits));
            assert_eq!(c, ErrorClass::KrishivIngestMarkExpires, "{text}");
            assert!(
                text.contains("delta.setTransactionRetentionDuration"),
                "{text}"
            );
            assert_eq!(env.latest(), latest, "no commit was made");
        }
    }
    // A write without a mark is taken.
    env.commit(&s, append("plain")).unwrap();
}

/// P3: a CHECK constraint in use refuses the write before anything is sent.
#[test]
fn a_gated_feature_in_use_writes_no_commit_file() {
    let env = Env::new();
    let mut actions = upgrade(1, 3);
    actions.push(constrained());
    env.write_commit(2, &actions);
    let s = env.snapshot();
    for limits in [fast(), own()] {
        let (c, m) = class(env.commit_with(&s, append("w"), limits));
        assert_eq!(c, ErrorClass::DeltaUnsupportedFeaturesForWrite, "{m}");
        assert!(m.contains("checkConstraints"), "{m}");
        assert_eq!(env.latest(), 2);
    }
}

/// P4: a winner that takes the table from the kernel's path to the own one: the commit lands
/// once, on the own path.
#[test]
fn a_winner_that_changes_the_path_lands_the_commit_once() {
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(2, &upgrade(1, 4));
    let c = env.commit(&s, append("w")).unwrap();
    assert_eq!((c.version, c.attempts), (3, 2));
    assert_eq!(landings(&env, "w.parquet"), [3]);
}

/// P4: the other way round, from a legacy protocol to a table-features one the kernel writes.
#[test]
fn a_winner_that_returns_the_kernels_path_lands_the_commit_once() {
    let env = Env::new();
    env.write_commit(2, &upgrade(1, 3));
    let s = env.snapshot();
    env.write_commit(
        3,
        &[
            json!({"commitInfo": {"operation": "UPGRADE PROTOCOL"}}),
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 7,
                "writerFeatures": ["appendOnly", "invariants", "checkConstraints"]}}),
        ],
    );
    let c = env.commit(&s, append("w")).unwrap();
    assert_eq!((c.version, c.attempts), (4, 2));
    assert_eq!(landings(&env, "w.parquet"), [4]);
}

/// P4: a winner that adds a constraint, or a feature Krishiv does not write, refuses the
/// rebased commit.
#[test]
fn a_winner_that_gates_the_table_refuses_the_commit() {
    let env = Env::new();
    let s = env.snapshot();
    let mut actions = upgrade(1, 3);
    actions.push(constrained());
    env.write_commit(2, &actions);
    let (c, m) = class(env.commit_with(&s, append("w"), own()));
    assert_eq!(c, ErrorClass::DeltaMetadataChanged, "{m}");
    assert_eq!(env.latest(), 2);

    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(
        2,
        &[
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 7,
            "writerFeatures": ["appendOnly", "invariants", "krishivUnknown"]}}),
        ],
    );
    let (c, m) = class(env.commit_with(&s, append("w"), own()));
    assert_eq!(c, ErrorClass::DeltaUnsupportedFeaturesForWrite, "{m}");
    assert_eq!(env.latest(), 2);
}

/// P5: writers of both paths append to one table at once; every commit lands exactly once.
#[test]
fn writers_of_both_paths_lose_no_commit() {
    const WRITERS: usize = 4;
    const COMMITS: usize = 5;
    let env = Env::new();
    std::thread::scope(|scope| {
        for w in 0..WRITERS {
            let env = &env;
            scope.spawn(move || {
                let limits = RetryLimits {
                    max_attempts: 1_000,
                    own_commit: w % 2 == 0,
                    ..fast()
                };
                for i in 0..COMMITS {
                    let s = env.snapshot();
                    let id = format!("w{w}-{i}");
                    env.commit_with(&s, append(&id), limits).unwrap();
                }
            });
        }
    });
    let commits = u64::try_from(WRITERS * COMMITS).unwrap();
    assert_eq!(env.latest(), 1 + commits);
    for w in 0..WRITERS {
        for i in 0..COMMITS {
            let file = format!("w{w}-{i}.parquet");
            assert_eq!(landings(&env, &file).len(), 1, "{file}");
        }
    }
}

/// P8: the put fails and wrote nothing: the same bytes are sent again, as a second attempt.
#[test]
fn a_failed_put_is_sent_again() {
    let env = Env::new();
    env.hooks.on_put(SECOND, false, || {});
    let c = env
        .commit_with(&env.snapshot(), append("w"), own())
        .unwrap();
    assert_eq!((c.version, c.attempts), (2, 2));
    assert_eq!(landings(&env, "w.parquet"), [2]);
}

/// P8: the put's answer is lost but the file is there: found by its write id, not sent again.
#[test]
fn a_put_whose_answer_was_lost_is_found() {
    let env = Env::new();
    env.hooks.on_put(SECOND, true, || {});
    let c = env
        .commit_with(&env.snapshot(), append("w"), own())
        .unwrap();
    assert_eq!((c.version, c.attempts), (2, 1));
    assert_eq!(env.latest(), 2);
}

/// P8: the put fails and another writer has the version: a lost race, rebased and landed once.
#[test]
fn a_failed_put_that_another_writer_won_is_rebased() {
    let env = Env::new();
    let s = env.snapshot();
    let file = env.dir.join(SECOND);
    let text: String = other_append("o.parquet", "y")
        .iter()
        .map(|a| format!("{a}\n"))
        .collect();
    env.hooks
        .on_put(SECOND, false, move || std::fs::write(file, text).unwrap());
    let c = env.commit_with(&s, append("w"), own()).unwrap();
    assert_eq!((c.version, c.attempts), (3, 2));
    assert_eq!(landings(&env, "w.parquet"), [3]);
}

/// P8: no attempt is left to resend with: the outcome stays unknown, with the put's failure in
/// the reason.
#[test]
fn a_failed_put_out_of_attempts_is_unknown() {
    let env = Env::new();
    env.hooks.on_put(SECOND, false, || {});
    let limits = RetryLimits {
        max_attempts: 0,
        ..own()
    };
    let (c, m) = class(env.commit_with(&env.snapshot(), append("w"), limits));
    assert_eq!(c, ErrorClass::KrishivDeltaCommitStateUnknown, "{m}");
    assert!(m.contains("[TASK_WRITE_FAILED]"), "{m}");
    assert_eq!(env.latest(), 1);
}

const ENABLE_ICT: &str = "delta.enableInCommitTimestamps";
const ICT_VERSION: &str = "delta.inCommitTimestampEnablementVersion";
const ICT_TIMESTAMP: &str = "delta.inCommitTimestampEnablementTimestamp";

/// A copy of the fixture whose newest commit (2) moves it to the table-features protocol.
fn writer_seven() -> Env {
    let env = Env::new();
    env.write_commit(
        2,
        &[
            json!({"commitInfo": {"operation": "UPGRADE PROTOCOL"}}),
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 7,
                "writerFeatures": ["appendOnly", "invariants"]}}),
        ],
    );
    env
}

/// `SET TBLPROPERTIES` that turns in-commit timestamps on, with their table feature.
fn enable_ict(s: &SnapshotRef) -> TableActions {
    let m = writer::with_config(&writer::read_metadata(s), &[(ENABLE_ICT, "true")]);
    TableActions {
        protocol: writer::upgrade(&["inCommitTimestamp"]).protocol,
        ..writer::evolve(m)
    }
}

/// Gives the commit file of `version` a modification time an hour from now, and returns it in
/// milliseconds: an enablement after it is dated from the file, not from the clock.
fn from_the_future(env: &Env, version: u64) -> i64 {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        + 3_600_000;
    let ms = u64::try_from(ms).unwrap();
    let file = env.dir.join(format!("_delta_log/{version:020}.json"));
    std::fs::File::options()
        .write(true)
        .open(file)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms))
        .unwrap();
    i64::try_from(ms).unwrap()
}

/// Asserts that commit `v` turned in-commit timestamps on, as of itself and at `ms`.
#[track_caller]
fn assert_ict_enabled(env: &Env, v: u64, ms: i64) {
    assert_eq!(info(env, v)["inCommitTimestamp"], ms);
    let log = env.log(v);
    let metadata = log.iter().find_map(|a| a.get("metaData")).unwrap();
    let configuration = &metadata["configuration"];
    assert_eq!(configuration[ENABLE_ICT], "true");
    assert_eq!(configuration[ICT_VERSION], v.to_string());
    assert_eq!(configuration[ICT_TIMESTAMP], ms.to_string());
}

/// The commit loop turns in-commit timestamps on, later than the previous commit's file, and the
/// next commit's timestamp is later still.
#[test]
fn in_commit_timestamps_are_turned_on() {
    let env = writer_seven();
    let file_ms = from_the_future(&env, 2);
    let s = env.snapshot();
    let staged = writer::metadata_only("SET TBLPROPERTIES", enable_ict(&s));
    let c = env.commit_with(&s, staged, own()).unwrap();
    assert_eq!((c.version, c.attempts), (3, 1));
    assert_ict_enabled(&env, 3, file_ms + 1);

    // The kernel reads the enablement, and both paths go on from it.
    for (version, own_commit) in [(4, true), (5, false)] {
        let file = format!("f{version}");
        env.commit_with(&env.snapshot(), append(&file), on_path(own_commit))
            .unwrap();
        assert_eq!(
            info(&env, version)["inCommitTimestamp"],
            file_ms + i64::try_from(version).unwrap() - 2
        );
    }
}

/// An enablement that lost a race names the version and the time it landed with.
#[test]
fn a_rebased_enablement_names_the_landed_version() {
    let env = writer_seven();
    let s = env.snapshot();
    env.write_commit(3, &other_append("o.parquet", "y"));
    let file_ms = from_the_future(&env, 3);
    let staged = writer::metadata_only("SET TBLPROPERTIES", enable_ict(&s));
    let c = env.commit_with(&s, staged, own()).unwrap();
    assert_eq!((c.version, c.attempts), (4, 2));
    assert_ict_enabled(&env, 4, file_ms + 1);
}

/// The enablements neither path writes, and the kernel's path writes none.
#[test]
fn other_enablements_of_in_commit_timestamps_write_no_commit_file() {
    let refused = |env: &Env, staged: StagedCommit, limits: RetryLimits| {
        let before = env.latest();
        let (c, m) = class(env.commit_with(&env.snapshot(), staged, limits));
        assert_eq!(c, ErrorClass::KrishivUnsupportedFeature, "{m}");
        assert!(m.contains(actions::ENABLE_ICT_FEATURE), "{m}");
        assert_eq!(env.latest(), before);
    };
    let env = writer_seven();
    let enable = || enable_ict(&env.snapshot());
    refused(
        &env,
        writer::metadata_only("SET TBLPROPERTIES", enable()),
        on_path(false),
    );
    let with_files = StagedCommit {
        actions: enable(),
        ..append("w")
    };
    refused(&env, with_files, own());

    let legacy = Env::new();
    let staged = writer::metadata_only("SET TBLPROPERTIES", enable_ict(&legacy.snapshot()));
    refused(&legacy, staged, own());
}
