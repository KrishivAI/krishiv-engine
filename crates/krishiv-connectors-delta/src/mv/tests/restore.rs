// SPDX-License-Identifier: Apache-2.0
//! The restore commit of a rewind (design 0.4-M4 §3).

use std::sync::atomic::{AtomicBool, Ordering};

use krishiv_exec::mv_table::{RestoreOutcome, RestoreRequest, RewindAttempt, RewindMark};

use super::delta_apply::{file, keyed};
use super::sink::committed;
use super::*;

fn mark(epoch: u64) -> RewindMark {
    RewindMark::new(epoch, RewindAttempt::Restore, "cat.db.mv").unwrap()
}

/// A rewind of `TABLE_ID` in epoch 9, planned at `head`.
fn request(head: u64, target: u64) -> RestoreRequest {
    RestoreRequest {
        mark: mark(9),
        table_id: TABLE_ID.to_owned(),
        head: v(head),
        target: v(target),
    }
}

impl Env {
    fn try_restore(&self, request: &RestoreRequest) -> Result<RestoreOutcome, KrishivError> {
        let sink = self.sink();
        self.rt.block_on(sink.restore(request))
    }

    fn restore(&self, head: u64, target: u64) -> RestoreOutcome {
        self.try_restore(&request(head, target)).unwrap()
    }

    /// Runs `f` once, right before the next commit of this table.
    fn before_commit(&self, f: impl Fn() + Send + Sync + 'static) {
        let root = url::Url::from_directory_path(self.log.parent().unwrap()).unwrap();
        let fired = AtomicBool::new(false);
        crate::mv::test_hooks::set_before_commit(
            &root,
            Arc::new(move || {
                if !fired.swap(true, Ordering::SeqCst) {
                    f();
                }
            }),
        );
    }
}

fn landed(outcome: &RestoreOutcome) -> u64 {
    match outcome {
        RestoreOutcome::Committed {
            version: TableVersion::Delta { version },
        } => *version,
        other => panic!("expected Committed, got {other:?}"),
    }
}

fn is_unchanged(outcome: &RestoreOutcome, at: u64) -> bool {
    matches!(outcome, RestoreOutcome::Unchanged { version } if *version == v(at))
}

fn is_no_op(outcome: &RestoreOutcome, at: u64) -> bool {
    matches!(outcome, RestoreOutcome::NoOp { version } if *version == v(at))
}

fn is_moved(outcome: &RestoreOutcome, to: u64) -> bool {
    matches!(outcome, RestoreOutcome::HeadMoved { head } if *head == v(to))
}

/// Three rows; epoch 1 deletes key 1 and epoch 2 key 2, both by deletion vector. The versions of
/// the three states.
fn deleted_twice() -> (Env, [u64; 3]) {
    let env = Env::seeded(vec![file(&[(1, 10), (2, 20), (3, 30)])]);
    let first = env.head();
    let second = committed(&env.apply(1, first, &keyed(&[(1, 10, -1)])).unwrap());
    let third = committed(&env.apply(2, second, &keyed(&[(2, 20, -1)])).unwrap());
    assert_eq!(env.kv(), [(3, 30)]);
    (env, [first, second, third])
}

/// The `kind` actions of `version`.
fn of_kind(env: &Env, version: u64, kind: &str) -> Vec<Value> {
    env.actions(version)
        .into_iter()
        .filter_map(|a| a.get(kind).cloned())
        .collect()
}

#[test]
fn a_restore_brings_back_the_deletion_vector_the_target_had() {
    let (env, [_, second, third]) = deleted_twice();
    let files = env.data_files();
    let at = landed(&env.restore(third, second));
    assert_eq!(at, third + 1);
    assert_eq!(env.kv(), [(2, 20), (3, 30)]);
    assert_eq!(env.data_files(), files, "a restore writes no data file");

    let (then, now) = (of_kind(&env, second, "add"), of_kind(&env, at, "add"));
    assert_eq!((then.len(), now.len()), (1, 1));
    for key in ["path", "size", "deletionVector", "partitionValues"] {
        assert_eq!(then[0][key], now[0][key], "{key}");
    }
    assert!(now[0]["deletionVector"].is_object());
    assert_eq!(now[0]["dataChange"], json!(true));
    let removes = of_kind(&env, at, "remove");
    assert_eq!(removes.len(), 1);
    assert_ne!(
        removes[0]["deletionVector"], now[0]["deletionVector"],
        "the head's vector is the one removed"
    );
    assert!(of_kind(&env, at, "metaData").is_empty());
    assert!(of_kind(&env, at, "protocol").is_empty());
    let txns = of_kind(&env, at, "txn");
    assert_eq!(txns.len(), 1);
    assert_eq!(txns[0]["appId"], json!(mark(9).to_string()));
    assert_eq!(txns[0]["version"], json!(9));
}

#[test]
fn a_restore_removes_files_added_later_and_can_itself_be_rewound() {
    let env = Env::seeded(vec![file(&[(1, 10)]), file(&[(2, 20)])]);
    let head = env.head();
    let at = landed(&env.restore(head, head - 1));
    assert_eq!(env.kv(), [(1, 10)]);
    let forward = RestoreRequest {
        mark: mark(10),
        ..request(at, head)
    };
    assert_eq!(landed(&env.try_restore(&forward).unwrap()), at + 1);
    assert_eq!(env.kv(), [(1, 10), (2, 20)]);
}

#[test]
fn a_replayed_restore_is_a_no_op_also_after_later_commits() {
    let (mut env, [_, second, third]) = deleted_twice();
    let at = landed(&env.restore(third, second));
    assert!(is_no_op(&env.restore(third, second), at));
    env.sync();
    env.commit(&[info("OPTIMIZE", &json!({}))]);
    assert!(is_no_op(&env.restore(third, second), at));
    assert_eq!(env.head(), at + 1);
}

#[test]
fn a_moved_head_writes_nothing() {
    let (mut env, [_, second, third]) = deleted_twice();
    env.sync();
    let moved = env.commit(&[info("OPTIMIZE", &json!({}))]);
    assert!(is_moved(&env.restore(third, second), moved));
    assert_eq!(env.head(), moved);
}

#[test]
fn a_commit_that_wins_the_race_stops_the_restore() {
    let (env, [_, second, third]) = deleted_twice();
    let log = env.log.clone();
    env.before_commit(move || {
        let text = format!("{}\n", info("OPTIMIZE", &json!({})));
        std::fs::write(log.join(format!("{:020}.json", third + 1)), text).unwrap();
    });
    assert!(is_moved(&env.restore(third, second), third + 1));
    assert_eq!(env.head(), third + 1);
    assert_eq!(env.kv(), [(3, 30)]);
}

#[test]
fn the_same_restore_from_another_server_wins_the_race_as_a_no_op() {
    let (env, [_, second, third]) = deleted_twice();
    let log = env.log.clone();
    env.before_commit(move || {
        let app = mark(9).to_string();
        let text = format!(
            "{}\n{}\n",
            info("RESTORE", &json!({})),
            json!({"txn": {"appId": app, "version": 9, "lastUpdated": now_ms()}})
        );
        std::fs::write(log.join(format!("{:020}.json", third + 1)), text).unwrap();
    });
    assert!(is_no_op(&env.restore(third, second), third + 1));
    assert_eq!(env.head(), third + 1);
}

#[test]
fn a_replaced_table_is_not_restored() {
    let (env, [_, second, third]) = deleted_twice();
    let other = RestoreRequest {
        table_id: "another-table".to_owned(),
        ..request(third, second)
    };
    match env.try_restore(&other).unwrap() {
        RestoreOutcome::NotClean(TableCheck::MetadataChanged { change, .. }) => {
            assert_eq!(change, MetadataChange::TableReplaced);
        }
        other => panic!("expected NotClean, got {other:?}"),
    }
    assert_eq!(env.head(), third);
}

#[test]
fn a_head_with_other_metadata_is_left_for_a_repair() {
    let mut cdf = mv_config();
    cdf["delta.enableChangeDataFeed"] = json!("true");
    let wider = json!([field("k", true), field("v", true), field("w", true)]);
    for (fields, config, says) in [
        (wider, mv_config(), "its schema"),
        (base_fields(), cdf, "delta.enableChangeDataFeed"),
    ] {
        let (mut env, [_, second, third]) = deleted_twice();
        env.sync();
        let head = env.alter(&fields, &[], &config);
        assert_eq!(head, third + 1);
        let err = env.try_restore(&request(head, second)).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivMvDeltaTableNeedsRepair
        );
        assert!(err.to_string().contains(says), "{err}");
        assert_eq!(env.head(), head);
    }
}

#[test]
fn a_target_with_the_same_files_writes_nothing() {
    let (mut env, [_, _, third]) = deleted_twice();
    assert!(is_unchanged(&env.restore(third, third), third));
    env.sync();
    let head = env.commit(&[info("OPTIMIZE", &json!({}))]);
    assert!(is_unchanged(&env.restore(head, third), head));
    assert_eq!(env.head(), head);
}

#[test]
fn a_vacuumed_file_is_refused_before_the_commit() {
    // The files of `own_commit` are only in the log.
    let mut env = Env::new();
    let target = env.head();
    let head = env.commit(&[
        info("DELETE", &json!({})),
        remove("own-0.parquet", true),
        add("later.parquet", true),
    ]);
    let err = env.try_restore(&request(head, target)).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::FailedReadFileFileNotExist,
        "{err}"
    );
    assert!(err.to_string().contains("own-0.parquet"), "{err}");
    assert_eq!(env.head(), head);
}

#[test]
fn rewind_head_descends_not_modified_externally() {
    let (env, [_, second, third]) = deleted_twice();
    let at = landed(&env.restore(third, second));
    // The next refresh checks from the version the rewind recorded.
    match env.check(at) {
        TableCheck::Clean { head } => assert_eq!(head, v(at)),
        other => panic!("expected Clean, got {other:?}"),
    }
    let next = committed(&env.apply(10, at, &keyed(&[(3, 30, -1)])).unwrap());
    assert_eq!(next, at + 1);
    assert_eq!(env.kv(), [(2, 20)]);
}

#[test]
fn the_newest_rewind_commit_is_found_by_its_mark() {
    let (env, [_, second, third]) = deleted_twice();
    let find = |m: &RewindMark| env.rt.block_on(env.mv.newest_rewind_commit(m)).unwrap();
    assert!(find(&mark(9)).is_none());
    let at = landed(&env.restore(third, second));
    let found = find(&mark(9)).unwrap();
    assert_eq!((found.version, found.epoch), (v(at), 9));
    assert_eq!(found.table_id, TABLE_ID);
    assert!(find(&mark(10)).is_none());
    // The view's own lookup does not take the restore for a refresh.
    let own = env.rt.block_on(env.mv.newest_own_commit(&own())).unwrap();
    assert_eq!(own.unwrap().version, v(third));
}
