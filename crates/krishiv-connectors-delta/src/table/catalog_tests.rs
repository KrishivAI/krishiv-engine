// SPDX-License-Identifier: Apache-2.0
//! Tables whose commits a catalog arbitrates ([`super::catalog`]): the oracle table
//! `vacuum-protocol-check` (version 1 has one file) made catalog-managed by version 2. Every odd
//! version from 3 on removes the file and every even one adds it again, so the number of files
//! says which version was read.

use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use serde_json::{Value, json};

use super::catalog::{CatalogCommit, CatalogTail};
use super::oracle_tests::{Env, metadata_of, protocol, with_commit};
use super::*;

const TABLE: &str = "vacuum-protocol-check";
const STAGED: &str = "_delta_log/_staged_commits";

fn commit_info(version: u64) -> Value {
    let at = 1_800_000_000_000 + version;
    json!({ "commitInfo": { "timestamp": at, "inCommitTimestamp": at, "operation": "WRITE" } })
}

/// The table at version 2, catalog-managed and wholly published.
fn managed() -> Env {
    let mut metadata = metadata_of(TABLE);
    metadata["metaData"]["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
    with_commit(
        TABLE,
        &[
            commit_info(2),
            protocol(
                &["vacuumProtocolCheck", "catalogManaged"],
                &["vacuumProtocolCheck", "catalogManaged", "inCommitTimestamp"],
            ),
            metadata,
        ],
    )
}

/// The text of `version`'s commit: see the module.
fn commit_text(env: &Env, version: u64) -> String {
    let log = std::fs::read_to_string(env.dir.join("_delta_log/00000000000000000001.json"));
    let add = log
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .find(|a| a.get("add").is_some())
        .unwrap();
    let action = if version.is_multiple_of(2) {
        add
    } else {
        json!({ "remove": {
            "path": add["add"]["path"],
            "deletionTimestamp": 1,
            "dataChange": true,
        }})
    };
    format!("{}\n{action}\n", commit_info(version))
}

fn publish(env: &Env, version: u64) {
    let file = env.dir.join(format!("_delta_log/{version:020}.json"));
    std::fs::write(file, commit_text(env, version)).unwrap();
}

/// Writes `version` as a staged commit only.
fn stage(env: &Env, version: u64) -> CatalogCommit {
    let file_name = format!("{version:020}.5b1f0c5e-0000-4000-8000-{version:012}.json");
    let text = commit_text(env, version);
    std::fs::create_dir_all(env.dir.join(STAGED)).unwrap();
    std::fs::write(env.dir.join(STAGED).join(&file_name), &text).unwrap();
    CatalogCommit {
        version,
        file_name,
        last_modified: 1_800_000_000_000,
        size: text.len() as u64,
    }
}

fn unstage(env: &Env, commit: &CatalogCommit) {
    std::fs::remove_file(env.dir.join(STAGED).join(&commit.file_name)).unwrap();
}

fn tail(commits: Vec<CatalogCommit>, latest: u64) -> CatalogTail {
    CatalogTail {
        commits,
        latest_version: Some(latest),
    }
}

fn open_at(
    env: &Env,
    catalog: CatalogTail,
    version: Option<u64>,
) -> Result<DeltaTable, KrishivError> {
    let options = OpenOptions {
        version,
        catalog: Some(catalog),
        ..OpenOptions::default()
    };
    env.block_on(DeltaTable::open_with(
        env.engine.clone(),
        options,
        &Config::new(),
    ))
}

/// The version read and its number of files.
#[track_caller]
fn read(env: &Env, catalog: CatalogTail) -> (u64, usize) {
    let table = open_at(env, catalog, None).unwrap();
    (table.version(), table.units().len())
}

#[track_caller]
fn refused(env: &Env, catalog: CatalogTail) {
    let e = open_at(env, catalog, None).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert!(e.message().contains("do not hold every commit"), "{e}");
}

#[test]
fn staged_commits_are_read_after_the_log() {
    let env = managed();
    let three = stage(&env, 3);
    assert_eq!(read(&env, tail(vec![three.clone()], 3)), (3, 0));
    let four = stage(&env, 4);
    assert_eq!(read(&env, tail(vec![three, four], 4)), (4, 1));
}

#[test]
fn an_older_version_is_read_below_and_inside_the_staged_commits() {
    let env = managed();
    let all = tail(vec![stage(&env, 3), stage(&env, 4)], 4);
    for (version, files) in [(1, 1), (2, 1), (3, 0), (4, 1)] {
        let table = open_at(&env, all.clone(), Some(version)).unwrap();
        assert_eq!((table.version(), table.units().len()), (version, files));
    }
    assert!(open_at(&env, all, Some(5)).is_err());
}

#[test]
fn a_long_tail_is_read_whole() {
    let env = managed();
    let commits = (3..=27).map(|v| stage(&env, v)).collect();
    assert_eq!(read(&env, tail(commits, 27)), (27, 0));
}

#[test]
fn a_wholly_published_table_is_read_from_its_log() {
    let env = managed();
    publish(&env, 3);
    assert_eq!(read(&env, tail(Vec::new(), 3)), (3, 0));
}

#[test]
fn a_log_behind_the_catalog_is_refused() {
    let env = managed();
    // Version 3 is nowhere.
    refused(&env, tail(Vec::new(), 3));
    // A gap between the log and the staged commits, inside them, and after them.
    refused(&env, tail(vec![stage(&env, 4)], 4));
    refused(&env, tail(vec![stage(&env, 3), stage(&env, 5)], 5));
    refused(&env, tail(vec![stage(&env, 3)], 4));
    // Commits without a latest version.
    let commits = vec![stage(&env, 3)];
    refused(
        &env,
        CatalogTail {
            commits,
            latest_version: None,
        },
    );
}

#[test]
fn a_commit_published_since_the_catalog_answered_is_read_from_the_log() {
    let env = managed();
    let three = stage(&env, 3);
    publish(&env, 3);
    // Both files are there, then only the published one.
    assert_eq!(read(&env, tail(vec![three.clone()], 3)), (3, 0));
    unstage(&env, &three);
    assert_eq!(read(&env, tail(vec![three], 3)), (3, 0));
}

#[test]
fn a_commit_newer_than_the_catalog_answer_is_not_read() {
    let env = managed();
    let three = stage(&env, 3);
    publish(&env, 3);
    publish(&env, 4);
    assert_eq!(read(&env, tail(vec![three], 3)), (3, 0));
    assert_eq!(read(&env, tail(Vec::new(), 3)), (3, 0));
}

#[test]
fn a_table_without_accepted_commits_is_read_at_the_log_s_latest() {
    let env = managed();
    for latest_version in [None, Some(0)] {
        let catalog = CatalogTail {
            commits: Vec::new(),
            latest_version,
        };
        assert_eq!(read(&env, catalog), (2, 1));
    }
}

#[test]
fn a_table_that_is_not_catalog_managed_is_read_plainly() {
    let env = Env::fixture(TABLE);
    assert_eq!(read(&env, CatalogTail::default()), (1, 1));
    let old = open_at(&env, CatalogTail::default(), Some(0)).unwrap();
    assert_eq!((old.version(), old.units().len()), (0, 0));
}
