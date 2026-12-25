// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::loader_frame`: which frames the ML data loader opens (ADR 0081). A folder of plain
//! Parquet files gives its row groups with their row counts; the files of a Delta or Iceberg table
//! read by path, a query the loader does not read and a reader whose rows a policy filters are
//! refused.
#![cfg(test)]
use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion, RowColumnPolicy};
use krishiv_session::{
    AccessDecision, AccessPolicy, DataFrame, Principal, PrincipalKind, Privilege, Securable,
    Session,
};

const UNSUPPORTED: &str = "KRISHIV_UNSUPPORTED_FEATURE";

/// Every read is allowed with a row and column policy.
struct FilteredReads;

impl AccessPolicy for FilteredReads {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if privilege == Privilege::Select {
            AccessDecision::AllowWith(RowColumnPolicy::default())
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

fn session() -> Session {
    Session::builder().build().unwrap()
}

/// Writes ten rows (`id` 0 to 9) as one Parquet file in `dir`.
fn write(s: &Session, dir: &Path) {
    let rows = block_on(s.sql("SELECT id FROM range(0, 10, 1, 1)")).unwrap();
    block_on(rows.write().parquet(dir.to_str().unwrap())).unwrap();
}

fn read(s: &Session, dir: &Path) -> DataFrame {
    s.read().parquet([dir.to_str().unwrap()])
}

/// The condition and message `df` is refused with.
fn refusal(df: &DataFrame) -> (String, String) {
    match block_on(df.loader_frame()) {
        Ok(_) => ("OK".to_owned(), String::new()),
        Err(e) => (e.error_class().name().to_owned(), e.to_string()),
    }
}

/// Creates an empty file `name` below `dir`.
fn touch(dir: &Path, name: &str) {
    let path = dir.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, "").unwrap();
}

#[test]
fn a_parquet_folder_opens_with_its_row_groups_counted() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = session();
    write(&s, &dir);

    let frame = block_on(read(&s, &dir).loader_frame()).unwrap();
    assert_eq!(frame.files().len(), 1);
    assert_eq!(frame.schema().field(0).name(), "id");
    let units = block_on(frame.units(false, 1)).unwrap();
    let rows: Vec<_> = units.iter().map(|u| (u.group_rows, u.size.rows)).collect();
    assert_eq!(rows, [(10, 10)]);

    // A filter's rows are counted by running the query.
    let few = block_on(
        read(&s, &dir)
            .filter_expr("id >= 7")
            .unwrap()
            .loader_frame(),
    )
    .unwrap();
    let units = block_on(few.units(true, 1)).unwrap();
    let rows: Vec<_> = units.iter().map(|u| (u.group_rows, u.size.rows)).collect();
    assert_eq!(rows, [(10, 3)]);
}

#[test]
fn the_files_of_a_delta_or_iceberg_table_are_refused() {
    // (the marker file, whether it lies in the folder read or in the one above, the lake named)
    let cases = [
        ("_delta_log/00000000000000000000.json", false, "Delta"),
        ("_delta_log/00000000000000000000.json", true, "Delta"),
        ("metadata/v1.metadata.json", false, "Iceberg"),
        ("metadata/v1.metadata.json", true, "Iceberg"),
    ];
    for (marker, above, lake) in cases {
        let tmp = tempfile::tempdir().unwrap();
        let table = tmp.path().join("table");
        let dir = table.join("data");
        let s = session();
        write(&s, &dir);
        touch(if above { &table } else { &dir }, marker);
        let (class, message) = refusal(&read(&s, &dir));
        assert_eq!(class, UNSUPPORTED, "{marker} above: {above}");
        assert!(
            message.contains(&format!("the files of a {lake} table")),
            "{message}"
        );
    }
}

#[test]
fn a_folder_that_only_looks_like_a_lake_table_opens() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = session();
    write(&s, &dir);
    // Another table beside it, and a `metadata` folder of something else.
    touch(tmp.path(), "other/_delta_log/00000000000000000000.json");
    touch(tmp.path(), "metadata/notes.json");
    assert_eq!(refusal(&read(&s, &dir)).0, "OK");
}

#[test]
fn a_query_of_more_than_one_row_per_row_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = session();
    write(&s, &dir);
    let df = read(&s, &dir);
    assert_eq!(refusal(&df.limit(3)).0, UNSUPPORTED);
    assert_eq!(refusal(&df.distinct()).0, UNSUPPORTED);
}

#[test]
fn a_reader_with_a_row_or_column_policy_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    write(&session(), &dir);
    let filtered = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(FilteredReads))
        .build()
        .unwrap();
    assert_eq!(refusal(&read(&filtered, &dir)).0, UNSUPPORTED);
}
