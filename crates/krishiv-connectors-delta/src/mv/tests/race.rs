// SPDX-License-Identifier: Apache-2.0
//! The Delta MV sink's full refresh that puts Q's schema back (`commit/revert.rs`) losing its race
//! or meeting a store failure: a foreign commit at the revert's version makes it retry at the next
//! one, keeping its files when the write context did not change; a failure after the put is a
//! landed commit, one before it an error.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_exec::mv_table::commit_overwrite;

use super::overwrite::{map_columns, new_metadata, wider, wider_rows};
use super::sink::{committed, group};
use super::*;
use crate::commit::revert::test_hooks::{self, Put};

/// The table root of `env`, as the engine has it.
fn root(env: &Env) -> Url {
    Url::from_directory_path(env.log.parent().unwrap()).unwrap()
}

/// The `add` paths of a commit file's text.
fn add_paths(text: &[u8]) -> Vec<String> {
    let mut paths: Vec<String> = text
        .split(|b| *b == b'\n')
        .filter(|l| !l.is_empty())
        .filter_map(|l| {
            let action: Value = serde_json::from_slice(l).unwrap();
            Some(action.get("add")?.get("path")?.as_str()?.to_owned())
        })
        .collect();
    paths.sort_unstable();
    paths
}

/// Before the first revert put, a foreign append lands at the revert's version; returns the add
/// paths of every attempt.
fn lose_the_first_race(env: &Env) -> Arc<Mutex<Vec<Vec<String>>>> {
    let attempts: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
    let (log, seen) = (env.log.clone(), Arc::clone(&attempts));
    test_hooks::set(
        &root(env),
        Arc::new(move |version, text| {
            let mut seen = seen.lock().unwrap_or_else(PoisonError::into_inner);
            if seen.is_empty() {
                let foreign = [info("WRITE", &json!({})), add("raced.parquet", true)];
                let text: String = foreign.iter().map(|a| format!("{a}\n")).collect();
                std::fs::write(log.join(format!("{version:020}.json")), text).unwrap();
            }
            seen.push(add_paths(text));
            Put::Normal
        }),
    );
    attempts
}

fn removed(env: &Env, version: u64) -> Vec<String> {
    let mut paths: Vec<String> = env
        .actions(version)
        .iter()
        .filter_map(|a| Some(a.get("remove")?.get("path")?.as_str()?.to_owned()))
        .collect();
    paths.sort_unstable();
    paths
}

#[test]
fn a_lost_revert_retries_at_the_next_version_with_the_same_files() {
    let mut env = Env::new();
    let head = env.head();
    let attempts = lose_the_first_race(&env);
    let version = committed(&env.overwrite_as(1, TABLE_ID, wider(), wider_rows(&[1, 2])));
    assert_eq!(version, head + 2, "the foreign commit took head + 1");
    let attempts = attempts.lock().unwrap().clone();
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    assert_eq!(attempts[0], attempts[1], "the head kept the write context");
    assert_eq!(attempts[1].len(), 1);
    assert_eq!(removed(&env, version), ["own-0.parquet", "raced.parquet"]);
    assert_eq!(new_metadata(&env, version).1["fields"][2]["name"], "w");
    assert_eq!(env.data_files(), 1);
    env.sync();
    assert!(matches!(env.check(version), TableCheck::Clean { .. }));
}

#[test]
fn a_lost_column_mapped_revert_rewrites_its_files_under_new_physical_names() {
    let mut env = Env::new();
    map_columns(&mut env);
    let head = env.head();
    let attempts = lose_the_first_race(&env);
    let version = committed(&env.overwrite_as(1, TABLE_ID, wider(), wider_rows(&[1])));
    assert_eq!(version, head + 2);
    let attempts = attempts.lock().unwrap().clone();
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    assert_ne!(
        attempts[0], attempts[1],
        "a new physical name is a new write context"
    );
    assert_eq!(removed(&env, version), ["own-0.parquet", "raced.parquet"]);
    assert_eq!(env.data_files(), 1, "the first attempt's file is deleted");
}

#[test]
fn a_store_failure_after_the_put_is_a_landed_commit() {
    let env = Env::new();
    let head = env.head();
    test_hooks::set(&root(&env), Arc::new(|_, _| Put::FailAfter));
    let version = committed(&env.overwrite_as(1, TABLE_ID, wider(), wider_rows(&[1])));
    assert_eq!(version, head + 1);
    assert_eq!(new_metadata(&env, version).1["fields"][2]["name"], "w");
}

#[test]
fn a_store_failure_before_the_put_is_an_error_and_commits_nothing() {
    let env = Env::new();
    let head = env.head();
    test_hooks::set(&root(&env), Arc::new(|_, _| Put::FailBefore));
    let sink = env.sink();
    let err = env
        .rt
        .block_on(commit_overwrite(
            &sink,
            &group(1),
            TABLE_ID,
            wider(),
            wider_rows(&[1]),
        ))
        .unwrap_err();
    assert!(err.to_string().contains("failed before the put"), "{err}");
    assert!(!env.log.join(format!("{:020}.json", head + 1)).exists());
}
