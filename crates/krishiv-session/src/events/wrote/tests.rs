// SPDX-License-Identifier: Apache-2.0

//! Tests of the outcome and version that a write puts on the `finished` event.

use krishiv_exec::planner::SkipReason;
use krishiv_plan::analyzer::{Privilege, Securable, TableIdent};

use super::super::StatementUses;
use super::*;

/// An Iceberg snapshot id above 2^53, where a JSON number would lose digits.
const BIG: i64 = 8_744_736_658_442_914_487;

fn table(catalog: &str, name: &str) -> Securable {
    Securable::Table(TableIdent {
        catalog: catalog.into(),
        namespace: vec!["a.b".into()],
        name: name.into(),
    })
}

fn uses(writes: &[(Securable, Privilege)]) -> RowUses {
    let uses = StatementUses::default();
    for (securable, privilege) in writes {
        uses.note_write(securable, *privilege);
    }
    uses.snapshot()
}

fn path() -> Securable {
    Securable::Path(krishiv_common::secret::OptionValue::Plain(
        "file:/out".into(),
    ))
}

fn iceberg(snapshot_id: Option<i64>) -> TableVersion {
    TableVersion::Iceberg {
        table_uuid: "u-1".into(),
        ref_name: "main".into(),
        snapshot_id,
    }
}

fn committed(version: TableVersion) -> TableWriteOutcome {
    TableWriteOutcome::Committed {
        version,
        rows: None,
        files_added: 1,
        files_removed: 0,
        bytes_added: None,
    }
}

fn written(target: &str, outcome: TableWriteOutcome) -> Written {
    Written {
        target: Wrote::of_request(target),
        outcome,
        table_uuid: Some("d-1".into()),
        location: Some("s3://b/t".into()),
    }
}

fn outcomes(uses: &RowUses) -> Vec<Option<&str>> {
    uses.writes.iter().map(|r| r.outcome.as_deref()).collect()
}

#[test]
fn both_privileges_of_a_created_table_say_the_same_commit() {
    let mut row = uses(&[
        (table("ice", "t"), Privilege::Create),
        (table("ice", "t"), Privilege::Modify),
    ]);
    row.wrote(&written("`ice`.`a.b`.`t`", committed(iceberg(Some(BIG)))));
    assert_eq!(row.writes.len(), 2);
    for r in row.writes.iter() {
        assert_eq!(r.outcome.as_deref(), Some("committed"));
        assert_eq!(r.location.as_deref(), Some("s3://b/t"));
        assert_eq!(r.format.as_deref(), Some("iceberg"));
        assert_eq!(r.table_uuid.as_deref(), Some("u-1"));
        assert_eq!(r.reference.as_deref(), Some("main"));
        let doc = r.to_json();
        assert_eq!(doc["snapshot_id"], "8744736658442914487");
        assert_eq!(doc["outcome"], "committed");
    }
}

#[test]
fn a_skipped_commit_names_the_unchanged_version_and_a_retry_the_first_one() {
    let mut row = uses(&[(table("ice", "t"), Privilege::Modify)]);
    row.wrote(&written(
        "`a.b`.`t`",
        TableWriteOutcome::Skipped {
            reason: SkipReason::EmptyCommit,
            base: iceberg(Some(7)),
        },
    ));
    assert_eq!(outcomes(&row), [Some("skipped")]);
    assert_eq!(row.writes[0].snapshot_id.as_deref(), Some("7"));

    let mut row = uses(&[(table("ice", "t"), Privilege::Modify)]);
    row.wrote(&written(
        "`a.b`.`t`",
        TableWriteOutcome::Deduplicated {
            version: iceberg(Some(5)),
        },
    ));
    assert_eq!(outcomes(&row), [Some("deduplicated")]);
    assert_eq!(row.writes[0].snapshot_id.as_deref(), Some("5"));
}

#[test]
fn a_delta_retry_names_no_version_since_it_may_be_a_later_one() {
    let version = TableVersion::Delta { version: 9 };
    let mut row = uses(&[(table("spark_catalog", "t"), Privilege::Modify)]);
    row.wrote(&written("`a.b`.`t`", committed(version.clone())));
    assert_eq!(row.writes[0].snapshot_id.as_deref(), Some("9"));
    assert_eq!(row.writes[0].table_uuid.as_deref(), Some("d-1"));
    row.wrote(&written(
        "`a.b`.`t`",
        TableWriteOutcome::Deduplicated { version },
    ));
    assert_eq!(outcomes(&row), [Some("deduplicated")]);
    let doc = row.writes[0].to_json();
    assert!(doc.get("snapshot_id").is_none(), "{doc}");
}

#[test]
fn a_name_fits_whole_parts_only() {
    let all = [(table("ice", "t"), Privilege::Modify)];
    for (name, fits) in [
        ("`ice`.`a.b`.`t`", true),
        ("`A.B`.`T`", true),
        ("`t`", true),
        ("`other`.`a.b`.`t`", false),
        ("`a.b`.`tt`", false),
    ] {
        let mut row = uses(&all);
        row.wrote(&written(name, committed(iceberg(Some(1)))));
        assert_eq!(row.writes[0].outcome.is_some(), fits, "{name}");
    }
}

#[test]
fn a_name_that_fits_two_tables_marks_neither() {
    let mut row = uses(&[
        (table("ice", "t"), Privilege::Modify),
        (table("lake", "t"), Privilege::Modify),
    ]);
    row.wrote(&written("`a.b`.`t`", committed(iceberg(Some(1)))));
    assert_eq!(outcomes(&row), [None, None]);
    row.wrote(&written("`lake`.`a.b`.`t`", committed(iceberg(Some(1)))));
    assert_eq!(outcomes(&row), [None, Some("committed")]);
}

#[test]
fn a_delta_table_named_by_its_path_is_the_path_entry() {
    let mut row = uses(&[(path(), Privilege::Modify)]);
    row.wrote(&written(
        "DELTA.`/out`",
        committed(TableVersion::Delta { version: 0 }),
    ));
    assert_eq!(outcomes(&row), [Some("committed")]);
    assert_eq!(row.writes[0].snapshot_id.as_deref(), Some("0"));
}

#[test]
fn files_are_pending_until_their_commit_is_known() {
    let mut row = uses(&[(path(), Privilege::Modify)]);
    row.files_pending();
    assert!(!row.is_pending(), "no file write was announced");
    row.files = Some(Wrote::Path);
    row.files_pending();
    assert!(row.is_pending());
    let mut failed = row.clone();
    row.files_settled(&Wrote::Path, Some(COMMITTED));
    assert!(!row.is_pending());
    assert_eq!(outcomes(&row), [Some("committed")]);
    // The row's state says that it failed.
    failed.files_settled(&Wrote::Path, None);
    assert!(!failed.is_pending());
    assert_eq!(outcomes(&failed), [None]);
}

#[test]
fn a_file_backed_table_takes_the_directory_written() {
    let target = Wrote::of_request("`spark_catalog`.`a.b`.`t`");
    let mut row = uses(&[(table("spark_catalog", "t"), Privilege::Modify)]);
    let mut writes = row.writes.to_vec();
    writes[0].location = None;
    row.writes = writes.into();
    row.files_location(&target, "file:/data/t");
    assert_eq!(row.writes[0].location.as_deref(), Some("file:/data/t"));
    // A location the catalog gave stays.
    row.files_location(&target, "file:/data/other");
    assert_eq!(row.writes[0].location.as_deref(), Some("file:/data/t"));
}
