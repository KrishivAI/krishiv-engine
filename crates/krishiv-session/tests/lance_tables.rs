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

/// The ids of `refs` read by path in SQL with the time travel `clause`.
fn travel(s: &Session, clause: &str) -> Result<Vec<i32>, KrishivError> {
    let query = format!("SELECT * FROM lance.`{}` {clause}", refs());
    block_on(async { s.sql(&query).await?.collect().await }).map(|b| ids(&b))
}

/// As lance-spark 0.9.0 reads the same table (`REFS.json`): digits are a version, quoted or not,
/// any other text is a tag, and a time after the last version reads the last one.
#[test]
fn sql_time_travel_reads_a_version_a_tag_and_a_time() {
    let s = Session::new().unwrap();
    for (clause, expected) in [
        ("VERSION AS OF 1", &[][..]),
        ("VERSION AS OF 2", &[1]),
        ("VERSION AS OF 3", &[1, 2]),
        ("VERSION AS OF 4", &[2]),
        ("VERSION AS OF '3'", &[1, 2]),
        ("FOR VERSION AS OF 2", &[1]),
        ("VERSION AS OF 'copy'", &[1]),
        ("TIMESTAMP AS OF '2990-01-01'", &[2]),
    ] {
        assert_eq!(travel(&s, clause).unwrap(), expected, "{clause}");
    }
    // Spark reads the last version; analysis has no query start to evaluate the clock with.
    let e = travel(&s, "TIMESTAMP AS OF current_timestamp()").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
}

/// `123` is also a tag of the table, and `b1` a branch: neither is what the clause names.
#[test]
fn sql_time_travel_to_what_the_table_lacks_is_an_error() {
    let s = Session::new().unwrap();
    for clause in [
        "VERSION AS OF 5",
        "VERSION AS OF '123'",
        "VERSION AS OF 'nope'",
        "VERSION AS OF 'b1'",
        "TIMESTAMP AS OF '1990-01-01'",
    ] {
        let e = travel(&s, clause).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivTimeTravelNotFound,
            "{clause}: {e}"
        );
    }
    let e = travel(&s, "VERSION AS OF 0").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInvalidFormatOptionValue,
        "{e}"
    );
}

#[test]
fn the_reader_time_travel_options_work_as_the_clause() {
    let s = Session::new().unwrap();
    for (options, expected) in [
        ([("versionAsOf", "3")], &[1, 2][..]),
        ([("versionAsOf", "copy")], &[1]),
        ([("timestampAsOf", "2990-01-01")], &[2]),
    ] {
        assert_eq!(read(&s, &options).unwrap(), expected, "{options:?}");
    }
    let e = read(&s, &[("timestampAsOf", "not a time")]).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::InvalidTimeTravelTimestampExprOption,
        "{e}"
    );
    for options in [
        [("versionAsOf", "2"), ("timestampAsOf", "2990-01-01")],
        [("versionAsOf", "2"), ("tag", "copy")],
    ] {
        let e = read(&s, &options).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::MultipleTimeTravelSpec,
            "{options:?}: {e}"
        );
    }
}

/// The clause and any option that also names what to read, even the same version.
#[test]
fn a_clause_and_an_option_that_both_name_a_version_are_an_error() {
    let s = Session::new().unwrap();
    for option in [
        "'versionAsOf' = '3'",
        "'timestampAsOf' = '2990-01-01'",
        "'version' = '3'",
        "'tag' = 'copy'",
        "'branch' = 'b1'",
    ] {
        let clause = format!("VERSION AS OF 3 WITH ({option})");
        let e = travel(&s, &clause).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::MultipleTimeTravelSpec,
            "{clause}: {e}"
        );
    }
}

#[test]
fn one_query_joins_two_versions_named_in_sql() {
    let s = Session::new().unwrap();
    let path = refs();
    let query = format!(
        "SELECT a.id FROM lance.`{path}` VERSION AS OF 3 a \
         JOIN lance.`{path}` VERSION AS OF 4 b ON a.id = b.id"
    );
    let rows = block_on(async { s.sql(&query).await?.collect().await }).unwrap();
    assert_eq!(ids(&rows), [2]);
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

/// lance-spark's `_rowid`, `_rowaddr` and so on are read by name and left out of `*`. The row of `refs`
/// is the first of its second fragment.
#[test]
fn hidden_columns_are_read_by_name_only() {
    let s = Session::new().unwrap();
    let rows = |query: &str| block_on(async { s.sql(query).await?.collect().await }).unwrap();
    let table = format!("lance.`{}`", refs());

    let all = rows(&format!("SELECT * FROM {table}"));
    let hidden = |b: &arrow_array::RecordBatch| {
        let schema = b.schema();
        schema.fields().iter().any(|f| f.name().starts_with('_'))
    };
    assert!(!all.is_empty() && !all.iter().any(hidden));

    let checks = "id, _rowid = 4294967296 AND _rowaddr = 4294967296 AND _fragid = 1 \
                  AND _row_created_at_version = 1 AND _row_last_updated_at_version = 1 AS ok";
    let read = rows(&format!("SELECT {checks} FROM {table}"));
    assert_eq!(ids(&read), [2]);
    let as_checked = |b: &arrow_array::RecordBatch| b.column(1).as_boolean().true_count();
    assert_eq!(read.iter().map(as_checked).sum::<usize>(), 1);

    for (filter, expected) in [
        ("_rowid = 4294967296", &[2][..]),
        ("_rowid = 0", &[]),
        // lance-spark 0.9.0 fails on this one.
        ("_fragid = 1", &[2]),
        ("_fragid = 0 OR id = 1", &[]),
    ] {
        let read = rows(&format!("SELECT id FROM {table} WHERE {filter}"));
        assert_eq!(ids(&read), expected, "{filter}");
    }
}

/// Copies the folder `from` to `to`, which does not exist yet.
#[cfg(unix)]
fn copy_folder(from: &Path, to: &Path) {
    std::fs::create_dir(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_folder(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A session that is not a server's, with a policy of its own: the table is in a folder the
/// policy allows, its data behind a link to one it does not.
#[cfg(unix)]
#[test]
fn a_sessions_policy_also_decides_about_the_files_a_table_leads_to() {
    let base = tempfile::tempdir().unwrap();
    let (allowed, other) = (base.path().join("allowed"), base.path().join("other"));
    std::fs::create_dir(&allowed).unwrap();
    let table = allowed.join("t");
    copy_folder(Path::new(&refs()), &table);
    std::fs::rename(table.join("data"), &other).unwrap();
    std::os::unix::fs::symlink(&other, table.join("data")).unwrap();

    let read = |roots: &[&Path]| {
        let policy = PathPrefixPolicy::new(roots, Arc::new(AllowAll)).unwrap();
        let s = Session::builder()
            .access_policy(Arc::new(policy))
            .build()
            .unwrap();
        let rows = s.read().format("lance").load([table.to_str().unwrap()]);
        block_on(rows.collect()).map(|b| ids(&b))
    };
    let e = read(&[&allowed]).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivInsufficientPermissions,
        "{e}"
    );
    assert_eq!(read(&[&allowed, &other]).unwrap(), [2]);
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
