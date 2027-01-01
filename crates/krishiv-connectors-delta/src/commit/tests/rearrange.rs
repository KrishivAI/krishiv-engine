// SPDX-License-Identifier: Apache-2.0
//! Commits of `OPTIMIZE` and `REORG`, which move rows between files without changing data. The
//! conflict rule is the one the `races` of `tests/fixtures/delta-4.4.1/OPTIMIZE.json` show:
//! only a winner that removes a file the operation read conflicts.

use super::*;
use crate::commit::actions::TableActions;
use crate::optimize::plan::Cube;

/// `operation` rewriting the file of partition `p = 'a b'` into `b.parquet`, having read just
/// that file.
fn rewrite(env: &Env, s: &SnapshotRef, operation: CommitOperation) -> StagedCommit {
    let removes = env.removes(s, "p=a%20b/");
    let read = ReadSet {
        files: remove_actions(&removes).unwrap(),
        ..ReadSet::default()
    };
    StagedCommit {
        operation,
        operation_parameters: vec![("predicate".to_owned(), Some("[]".to_owned()))],
        removes: vec![removes],
        ..staged("w", vec![add("b.parquet", Some("a b"))], read)
    }
}

/// A `DELETE` of the file whose path starts with `prefix`.
fn delete(env: &Env, s: &SnapshotRef, prefix: &str) -> StagedCommit {
    StagedCommit {
        operation: CommitOperation::Delete,
        removes: vec![env.removes(s, prefix)],
        ..staged("winner", Vec::new(), ReadSet::default())
    }
}

#[test]
fn a_rewrite_is_recorded_as_changing_no_data() {
    for (operation, name) in [
        (CommitOperation::Optimize, "OPTIMIZE"),
        (CommitOperation::Reorg, "REORG"),
    ] {
        let env = Env::new();
        let s = env.snapshot();
        let c = env.commit(&s, rewrite(&env, &s, operation)).unwrap();
        let log = env.log(c.version);
        let info = log.iter().find_map(|a| a.get("commitInfo")).unwrap();
        assert_eq!(info["operation"], name);
        assert_eq!(info["isolationLevel"], "SnapshotIsolation");
        assert_eq!(info["isBlindAppend"], false);
        assert_eq!(info["readVersion"], 1);
        for kind in ["add", "remove"] {
            let files: Vec<&Value> = log.iter().filter_map(|a| a.get(kind)).collect();
            assert_eq!(files.len(), 1, "{name}: {kind}");
            assert_eq!(files[0]["dataChange"], false, "{name}: {kind}");
        }
    }
}

#[test]
fn appends_and_removals_elsewhere_do_not_conflict_with_a_rewrite() {
    let env = Env::new();
    let s = env.snapshot();
    // Into the partition being rewritten, then a removal in another one.
    env.commit(
        &s,
        staged(
            "append",
            vec![add("a.parquet", Some("a b"))],
            ReadSet::default(),
        ),
    )
    .unwrap();
    env.commit(&s, delete(&env, &s, "p=a%253Db/")).unwrap();
    let c = env
        .commit(&s, rewrite(&env, &s, CommitOperation::Optimize))
        .unwrap();
    assert_eq!(c.version, 4);
    let log = env.log(4);
    let info = log.iter().find_map(|a| a.get("commitInfo")).unwrap();
    assert_eq!(info["readVersion"], 1, "the version it read, as Delta");
}

#[test]
fn a_winner_that_removed_a_rewritten_file_conflicts() {
    for operation in [CommitOperation::Optimize, CommitOperation::Reorg] {
        let env = Env::new();
        let s = env.snapshot();
        env.commit(&s, delete(&env, &s, "p=a%20b/")).unwrap();
        let (c, m) = class(env.commit(&s, rewrite(&env, &s, operation)));
        assert_eq!(
            c,
            ErrorClass::DeltaConcurrentDeleteReadWithPartitionHint,
            "{m}"
        );
        assert!(m.contains("(committed at version 2)"), "{m}");
    }
}

#[test]
fn a_rewrite_conflicts_with_a_metadata_change() {
    // Delta then plans the rewrite again on the newest snapshot; the caller does that.
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(
        2,
        &[
            json!({"commitInfo": {"operation": "SET TBLPROPERTIES"}}),
            metadata_partitioned_by(&["p"]),
        ],
    );
    let (c, m) = class(env.commit(&s, rewrite(&env, &s, CommitOperation::Optimize)));
    assert_eq!(c, ErrorClass::DeltaMetadataChanged, "{m}");
}

#[test]
fn a_clustered_file_is_tagged_with_its_cube() {
    for own_commit in [false, true] {
        clustered_file_is_tagged(on_path(own_commit));
    }
}

fn clustered_file_is_tagged(limits: RetryLimits) {
    let env = Env::new();
    let s = env.snapshot();
    let cube = Cube {
        id: "c-1".to_owned(),
        columns: vec!["x".to_owned(), "a \"b\"".to_owned()],
    };
    let mut staged = rewrite(&env, &s, CommitOperation::Optimize);
    staged.adds.push(add("plain.parquet", Some("a b")));
    staged.actions = TableActions {
        cubes: [("b.parquet".to_owned(), cube)].into(),
        ..TableActions::default()
    };
    let version = env.commit_with(&s, staged, limits).unwrap().version;
    let log = env.log(version);
    let add_of = |path: &str| {
        log.iter()
            .filter_map(|a| a.get("add"))
            .find(|a| a["path"] == path)
            .unwrap()
    };
    // As delta-spark writes them (`cluster_create_insert_optimize` of the goldens).
    assert_eq!(
        add_of("b.parquet")["tags"],
        json!({"ZCUBE_ID": "c-1", "ZCUBE_ZORDER_BY": r#"["x","a \"b\""]"#})
    );
    assert_eq!(add_of("b.parquet")["clusteringProvider"], "liquid");
    assert_eq!(add_of("b.parquet")["dataChange"], false);
    let plain = add_of("plain.parquet");
    assert!(
        plain.get("tags").is_none() && plain.get("clusteringProvider").is_none(),
        "{plain}"
    );
    // The kernel still reads the table.
    assert_eq!(env.snapshot().version(), version);
}

/// Delta writes these parameters of `OPTIMIZE` as JSON booleans and the others as strings.
#[test]
fn flag_parameters_are_booleans_on_both_paths() {
    for own_commit in [false, true] {
        let env = Env::new();
        let s = env.snapshot();
        let mut staged = rewrite(&env, &s, CommitOperation::Optimize);
        staged.operation_parameters = [
            ("predicate", Some("[]")),
            ("auto", Some("false")),
            ("isFull", Some("true")),
            ("zOrderBy", None),
        ]
        .map(|(k, v)| (k.to_owned(), v.map(str::to_owned)))
        .into();
        let c = env.commit_with(&s, staged, on_path(own_commit)).unwrap();
        let info = env.log(c.version)[0]["commitInfo"].clone();
        let mut parameters = info["operationParameters"].clone();
        // A null is left out or written as null: readers see the same.
        let map = parameters.as_object_mut().unwrap();
        map.retain(|_, v| !v.is_null());
        assert_eq!(
            parameters,
            json!({"predicate": "[]", "auto": false, "isFull": true}),
            "own path: {own_commit}"
        );
    }
}
