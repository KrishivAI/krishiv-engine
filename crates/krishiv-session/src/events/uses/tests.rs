// SPDX-License-Identifier: Apache-2.0

//! Tests of what a statement's analysis, authorization and planning record as read.

use std::collections::BTreeSet;

use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::TableIdent;

use super::*;

/// An Iceberg snapshot id above 2^53, where a JSON number would lose digits.
const BIG: &str = "8744736658442914487";

fn table(name: &str) -> Securable {
    Securable::Table(TableIdent {
        catalog: "ice".into(),
        namespace: vec!["a.b".into(), "c".into()],
        name: name.into(),
    })
}

fn select(securable: Securable, columns: &[&str]) -> SecurableUse {
    SecurableUse {
        securable,
        privilege: Privilege::Select,
        columns: columns
            .iter()
            .map(|c| (*c).to_owned())
            .collect::<BTreeSet<_>>(),
        whole: columns.is_empty(),
    }
}

fn at(snapshot: &str) -> TableIdentity {
    let mut t = TableIdentity::of_format("iceberg");
    t.table_uuid = Some("u-1".into());
    t.snapshot_id = Some(snapshot.into());
    t.location = Some("s3://secret-bucket/t".into());
    t
}

fn versions(reads: &[SecurableRef]) -> Vec<Option<&str>> {
    reads.iter().map(|r| r.snapshot_id.as_deref()).collect()
}

#[test]
fn a_read_says_which_version_of_which_table_and_never_where_it_is() {
    let uses = StatementUses::default();
    uses.note_reads(&[select(table("t"), &["x"])]);
    uses.set_identities(vec![ReadIdentity::new(&table("t"), at(BIG))]);
    let used = uses.snapshot();
    assert_eq!(used.reads.len(), 1);
    assert_eq!(
        used.reads[0].location.as_deref(),
        Some("s3://secret-bucket/t")
    );
    let doc = used.reads[0].to_json();
    assert_eq!(
        doc,
        serde_json::json!({
            "kind": used.reads[0].kind,
            "name": used.reads[0].name,
            "privilege": "SELECT",
            "columns": ["x"],
            "catalog": "ice",
            "schema": "`a.b`.c",
            "table": "t",
            "format": "iceberg",
            "table_uuid": "u-1",
            "snapshot_id": BIG,
        })
    );
    assert!(doc.to_string().contains(&format!("\"{BIG}\"")));
}

#[test]
fn members_that_are_not_known_are_absent() {
    let r = SecurableRef::new(
        &Securable::Path(OptionValue::Plain("/data/x".into())),
        Privilege::Select,
        vec![],
    );
    let doc = r.to_json();
    let keys: Vec<&String> = doc.as_object().unwrap().keys().collect();
    assert_eq!(keys.len(), 4, "{keys:?}");
}

#[test]
fn a_table_at_two_versions_is_two_reads_and_a_self_join_is_one() {
    let uses = StatementUses::default();
    uses.note_reads(&[select(table("t"), &["x"]), select(table("u"), &[])]);
    uses.set_identities(vec![
        ReadIdentity::new(&table("t"), at("1")),
        ReadIdentity::new(&table("t"), at("2")),
        ReadIdentity::new(&table("t"), at("1")),
    ]);
    let used = uses.snapshot();
    assert_eq!(versions(&used.reads), [Some("1"), Some("2"), None]);
    assert_eq!(used.reads[1].columns, ["x"]);
    assert_eq!(used.reads[2].table.as_deref(), Some("u"));
}

#[test]
fn a_second_planning_replaces_the_versions_and_a_new_analysis_starts_without() {
    let uses = StatementUses::default();
    uses.note_write(&table("target"), Privilege::Modify);
    uses.note_reads(&[select(table("t"), &["x"])]);
    uses.set_identities(vec![ReadIdentity::new(&table("t"), at("1"))]);
    uses.set_identities(vec![ReadIdentity::new(&table("t"), at("2"))]);
    assert_eq!(versions(&uses.snapshot().reads), [Some("2")]);
    let next = uses.carrying_writes();
    assert_eq!(next.identities(), []);
    assert_eq!(next.snapshot().reads.len(), 0);
    assert_eq!(next.snapshot().writes.len(), 1);
}

#[test]
fn the_statements_own_reads_take_the_versions_of_the_query_it_runs() {
    let (query, statement) = (StatementUses::default(), StatementUses::default());
    query.note_reads(&[select(table("t"), &["x"])]);
    query.set_identities(vec![
        ReadIdentity::new(&table("t"), at("1")),
        ReadIdentity::new(&table("t"), at("2")),
    ]);
    statement.note_reads(&[select(table("t"), &["y"]), select(table("u"), &["z"])]);
    for used in [
        query.snapshot_with(&statement),
        statement.snapshot_with(&query),
    ] {
        let mut t: Vec<_> = used
            .reads
            .iter()
            .filter(|r| r.table.as_deref() == Some("t"))
            .map(|r| {
                let mut columns = r.columns.clone();
                columns.sort();
                (r.snapshot_id.clone().unwrap(), columns)
            })
            .collect();
        t.sort();
        let both = vec!["x".to_owned(), "y".to_owned()];
        assert_eq!(t, [("1".to_owned(), both.clone()), ("2".to_owned(), both)]);
        assert_eq!(used.reads.len(), 3);
    }
}
