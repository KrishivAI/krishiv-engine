// SPDX-License-Identifier: Apache-2.0
//! Lance tables read through the session (feature `lance`): a table written by lance-spark 0.9.0
//! on Spark 4.2.0 (`tests/fixtures/lance-spark-0.9.0/`), by path, at a version and a
//! tag, and what a read refuses.
#![cfg(test)]

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::{AllowAll, PathPrefixPolicy, Principal, PrincipalKind, Session};

/// The table `refs`; reading it writes nothing.
fn refs() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/lance-spark-0.9.0/refs")
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned()
}

fn ids(batches: &[arrow_array::RecordBatch]) -> Vec<i32> {
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect();
    ids.sort_unstable();
    ids
}

/// The ids of `refs` read with `options`.
fn read(s: &Session, options: &[(&str, &str)]) -> Result<Vec<i32>, KrishivError> {
    let mut reader = s.read().format("lance");
    for (key, value) in options {
        reader = reader.option(key, value);
    }
    block_on(reader.load([&refs()]).collect()).map(|b| ids(&b))
}

#[test]
fn a_table_is_read_at_its_latest_version_a_version_and_a_tag() {
    let s = Session::new().unwrap();
    for (options, expected) in [
        (&[][..], &[2][..]),
        (&[("version", "1")], &[]),
        (&[("version", "2")], &[1]),
        (&[("version", "3")], &[1, 2]),
        (&[("version", "4")], &[2]),
        (&[("tag", "copy")], &[1]),
        (&[("tag", "latest")], &[2]),
        (&[("tag", "123")], &[2]),
    ] {
        assert_eq!(read(&s, options).unwrap(), expected, "{options:?}");
    }
}

/// A branch names the folder its data was written in, which the copied table no longer has; the
/// connector's own tests read a branch in place.
#[test]
fn a_branch_of_a_copied_table_looks_for_its_data_in_the_folder_it_was_made_in() {
    let s = Session::new().unwrap();
    for branch in ["b1", "x/y"] {
        let e = read(&s, &[("branch", branch)]).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::FailedReadFileFileNotExist,
            "{e}"
        );
        assert!(e.to_string().contains("/out/wh/"), "{e}");
    }
}

#[test]
fn a_version_or_name_the_table_lacks_and_two_at_once_are_errors() {
    let s = Session::new().unwrap();
    for options in [[("version", "99")], [("tag", "nope")], [("branch", "nope")]] {
        let e = read(&s, &options).unwrap_err();
        assert_ne!(
            e.error_class(),
            ErrorClass::InternalError,
            "{options:?}: {e}"
        );
    }
    let e = read(&s, &[("version", "0")]).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidFormatOptionValue,
        "{e}"
    );
    let e = read(&s, &[("version", "2"), ("tag", "copy")]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::MultipleTimeTravelSpec, "{e}");
}

#[test]
fn two_versions_of_a_table_in_one_query_are_two_tables() {
    let s = Session::new().unwrap();
    let path = refs();
    let at = |version: &str| {
        s.read()
            .format("lance")
            .option("version", version)
            .load([&path])
    };
    let rows = block_on(at("2").union(&at("3")).collect()).unwrap();
    assert_eq!(ids(&rows), [1, 1, 2]);
}

#[test]
fn a_declared_schema_is_refused() {
    let s = Session::new().unwrap();
    let e = block_on(
        s.read()
            .format("lance")
            .schema_ddl("id INT")
            .unwrap()
            .load([&refs()])
            .collect(),
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
}

#[test]
fn a_folder_without_a_table_is_path_not_found() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let e = block_on(
        s.read()
            .format("lance")
            .load([dir.path().to_str().unwrap()])
            .collect(),
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::PathNotFound, "{e}");
}

#[test]
fn a_server_reads_a_table_only_under_its_allowed_folders() {
    let table = refs();
    let folder = Path::new(&table).parent().unwrap().to_str().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    for (root, allowed) in [(folder, true), (elsewhere.path().to_str().unwrap(), false)] {
        let config = Config::from_pairs([("krishiv.io.local.allowedRoots", root)])
            .unwrap()
            .0;
        let policy = PathPrefixPolicy::from_config(&config, Arc::new(AllowAll)).unwrap();
        let s = Session::builder()
            .principal(Principal::new("reader", PrincipalKind::User))
            .access_policy(Arc::new(policy))
            .build()
            .unwrap();
        let result = read(&s, &[]);
        if allowed {
            assert_eq!(result.unwrap(), [2]);
        } else {
            let e = result.unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivInsufficientPermissions,
                "{e}"
            );
        }
    }
}

/// The runtime keeps Lance's file metadata across queries, up to
/// `krishiv.lance.metadataCache.maxBytes`; `0` keeps none.
#[test]
fn the_metadata_cache_saves_reads_up_to_its_configured_size() {
    // The bytes a second query over the same table reads.
    let second_read = |size: &str| {
        let s = Session::builder()
            .config("krishiv.lance.metadataCache.maxBytes", size)
            .build()
            .unwrap();
        let bytes = || s.runtime().io_totals().bytes_read.load(Ordering::Relaxed);
        assert_eq!(read(&s, &[]).unwrap(), [2]);
        let first = bytes();
        assert!(first > 0);
        assert_eq!(read(&s, &[]).unwrap(), [2]);
        bytes() - first
    };
    let (cached, uncached) = (second_read("64m"), second_read("0"));
    assert!(cached < uncached, "{cached} < {uncached}");
}
