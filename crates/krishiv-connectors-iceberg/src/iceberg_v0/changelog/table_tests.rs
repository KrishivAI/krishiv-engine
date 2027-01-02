// SPDX-License-Identifier: Apache-2.0
//! `t.changes` read through the executor: the rows of the Spark ranges of `spark_tests`, whole and projected, and how a
//! snapshot's files are dealt out.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::{Canonical, TableVersionSpec};
use krishiv_types::StructType;
use serde_json::json;

use super::range::{ChangelogOptions, range_changes};
use super::rows::tests::{Rows, table_at};
use super::spark_tests::{Changes, index, open, spark};
use super::table::{ChangesProvider, pieces};
use crate::iceberg_v0::oracle_tests::Oracle;
use crate::iceberg_v0::provider_tests::{Session, cell, session};
use crate::iceberg_v0::table::IcebergMetadata;
use crate::plan::{ReadDialect, ReadRequest, VersionSpec};

fn metadata(o: &Oracle) -> IcebergMetadata {
    let document = serde_json::to_value(o.table.table.metadata()).unwrap();
    IcebergMetadata::from_json(document).unwrap()
}

fn columns(metadata: &IcebergMetadata) -> Result<StructType, KrishivError> {
    let request = ReadRequest::default();
    Ok(metadata
        .read_changes(ReadDialect::Current, &request, None)?
        .columns)
}

/// A session whose table `t` is the changes of `o` in the range of `options`.
fn reading(o: &Oracle, options: &[(&str, &str)]) -> Result<Session, KrishivError> {
    let table = Arc::clone(&o.table);
    let config = Config::new();
    let (at, options) = (VersionSpec::Current, owned(options));
    let open = ChangesProvider::open(table, &at, ReadDialect::Current, &options, &config);
    let provider = o.rt.block_on(open)?;
    let columns = columns(&metadata(o))?;
    Ok(session(vec![("t", columns, Arc::new(provider))]))
}

fn owned(options: &[(&str, &str)]) -> BTreeMap<String, String> {
    let own = |(k, v): &(&str, &str)| ((*k).to_owned(), (*v).to_owned());
    options.iter().map(own).collect()
}

/// The rows of `sql`, as text, in order.
fn lines(s: &Session, sql: &str) -> Vec<Vec<String>> {
    let mut out: Vec<Vec<String>> = Vec::new();
    for batch in s.run(sql).unwrap() {
        for row in 0..batch.num_rows() {
            out.push(batch.columns().iter().map(|c| cell(c, row)).collect());
        }
    }
    out.sort();
    out
}

/// `(from, to]` as options.
fn ids(from: i64, to: i64) -> [(&'static str, String); 2] {
    [
        ("start-snapshot-id", from.to_string()),
        ("end-snapshot-id", to.to_string()),
    ]
}

fn as_str<'a>(options: &'a [(&'a str, String)]) -> Vec<(&'a str, &'a str)> {
    options.iter().map(|(k, v)| (*k, v.as_str())).collect()
}

/// The rows of a session's `t`, summed per snapshot as Spark's changelog view sums them.
fn changes(s: &Session) -> Changes {
    let mut got = Changes::new();
    for row in lines(s, "SELECT * FROM t") {
        let (data, added) = row.split_at(row.len() - 3);
        let weight = match added[0].as_str() {
            "INSERT" => 1,
            "DELETE" => -1,
            other => panic!("change type {other}"),
        };
        let at = (added[1].parse().unwrap(), added[2].parse().unwrap());
        *got.entry(at)
            .or_default()
            .entry(data.join("|"))
            .or_default() += weight;
    }
    for rows in got.values_mut() {
        rows.retain(|_, weight| *weight != 0);
    }
    got.retain(|_, rows| !rows.is_empty());
    got
}

#[test]
fn the_rows_of_every_range_are_those_of_spark() {
    let mut compared = 0;
    for name in ["cow", "duplicates", "overwritten", "evolved", "rolled_back"] {
        let (o, table, snapshots) = open(name);
        for range in table["ranges"].as_array().unwrap() {
            let at = |end: &str| snapshots[index(&range[end])];
            let options = ids(at("start"), at("end"));
            let s = reading(&o, &as_str(&options)).unwrap();
            assert_eq!(changes(&s), spark(range, &snapshots), "{name} {options:?}");
            compared += 1;
        }
    }
    assert_eq!(compared, 21 + 3 + 3 + 6 + 2);
}

#[test]
fn a_projection_and_a_count_read_the_rows_of_the_whole_scan() {
    let (o, _, snapshots) = open("cow");
    let options = ids(snapshots[0], *snapshots.last().unwrap());
    let s = reading(&o, &as_str(&options)).unwrap();
    let whole = lines(&s, "SELECT * FROM t");
    let mut want: Vec<Vec<String>> = whole
        .iter()
        .map(|r| {
            let n = r.len();
            vec![r[n - 1].clone(), r[0].clone(), r[n - 3].clone()]
        })
        .collect();
    want.sort();
    let first = columns(&metadata(&o)).unwrap().fields()[0]
        .name()
        .to_owned();
    let sql = format!("SELECT _commit_snapshot_id, {first}, _change_type FROM t");
    assert_eq!(lines(&s, &sql), want);
    let count = vec![vec![whole.len().to_string()]];
    assert_eq!(lines(&s, "SELECT count(*) FROM t"), count);
    let later = whole.iter().filter(|r| r[r.len() - 2] != "0").count();
    assert!(later > 0 && later < whole.len());
    let sql = "SELECT count(*) FROM t WHERE _change_ordinal > 0";
    assert_eq!(lines(&s, sql), vec![vec![later.to_string()]]);
}

/// Spark refuses the range; with Krishiv's option its rows turn the first snapshot into the last.
#[test]
fn a_range_with_delete_files_is_refused_unless_asked_for() {
    for name in ["pos_deletes", "dvs"] {
        let (o, _, snapshots) = open(name);
        let (from, to) = (snapshots[0], *snapshots.last().unwrap());
        let mut options = ids(from, to).to_vec();
        let refused = reading(&o, &as_str(&options)).err().unwrap();
        let class = ErrorClass::KrishivIcebergChangelogDeleteFiles;
        assert_eq!(refused.error_class(), class, "{name}");
        options.push(("krishiv.read-delete-files", "true".to_owned()));
        let s = reading(&o, &as_str(&options)).unwrap();
        let mut sum: Rows = table_at(&o.rt, &o.table, from);
        for rows in changes(&s).into_values() {
            for (row, weight) in rows {
                *sum.entry(row).or_default() += weight;
            }
        }
        sum.retain(|_, weight| *weight != 0);
        assert_eq!(sum, table_at(&o.rt, &o.table, to), "{name}");
    }
}

#[test]
fn whole_files_are_dealt_out_in_pieces_and_diffed_ones_are_not() {
    let every = |name: &str, more: &[(&str, &str)]| {
        let (o, _, _) = open(name);
        let options = ChangelogOptions::parse(more.iter().copied()).unwrap();
        o.rt.block_on(range_changes(&o.table, &options)).unwrap()
    };
    let mut split = false;
    for snapshot in every("cow", &[]) {
        let paths = |s: &super::SnapshotChanges| -> Vec<String> {
            s.changes.iter().map(|c| format!("{c:?}")).collect()
        };
        let (id, ordinal, all) = (snapshot.snapshot_id, snapshot.ordinal, paths(&snapshot));
        assert_eq!(pieces(snapshot.clone(), u64::MAX).len(), 1);
        let one_each = pieces(snapshot, 1);
        assert_eq!(one_each.len(), all.len());
        assert!(
            one_each
                .iter()
                .all(|p| (p.snapshot_id, p.ordinal) == (id, ordinal))
        );
        assert_eq!(one_each.iter().flat_map(paths).collect::<Vec<_>>(), all);
        split |= all.len() > 1;
    }
    assert!(split);
    let deletes = every("pos_deletes", &[("krishiv.read-delete-files", "true")]);
    let diffed = deletes
        .into_iter()
        .filter(|s| !s.changes.iter().all(super::rows::is_bare));
    let counts: Vec<usize> = diffed.map(|s| pieces(s, 1).len()).collect();
    assert!(
        !counts.is_empty() && counts.iter().all(|n| *n == 1),
        "{counts:?}"
    );
}

#[test]
fn a_table_with_a_column_of_a_changelog_is_refused() {
    let (o, _, _) = open("cow");
    let mut document = serde_json::to_value(o.table.table.metadata()).unwrap();
    let schemas = document["schemas"].as_array_mut().unwrap();
    for schema in schemas {
        schema["fields"][0]["name"] = json!("_change_type");
    }
    let metadata = IcebergMetadata::from_json(document).unwrap();
    let refused = columns(&metadata).unwrap_err();
    assert!(refused.to_string().contains("_change_type"), "{refused}");
}

#[test]
fn a_version_of_the_changes_is_refused_as_each_spark_does() {
    let (o, _, _) = open("cow");
    let metadata = metadata(&o);
    let clause = ReadRequest {
        clause: Some(TableVersionSpec::Version("1".to_owned())),
        ..ReadRequest::default()
    };
    let read = |dialect, request| metadata.read_changes(dialect, request, None);
    for (dialect, request, message) in [
        (
            ReadDialect::Legacy,
            &clause,
            "AS OF is not supported for changelogs",
        ),
        (
            ReadDialect::Current,
            &clause,
            "Can't time travel in changelog",
        ),
    ] {
        let refused = read(dialect, request).unwrap_err().to_string();
        assert!(refused.contains(message), "{refused}");
    }
    let options = owned(&[("Branch", "main")]);
    let (at, config) = (VersionSpec::Current, Config::new());
    let open = |dialect| {
        o.rt.block_on(ChangesProvider::open(
            Arc::clone(&o.table),
            &at,
            dialect,
            &options,
            &config,
        ))
    };
    let refused = open(ReadDialect::Legacy).unwrap_err().to_string();
    let message = "Cannot set neither snapshot-id, as-of-timestamp, branch and tag for changelogs";
    assert!(refused.contains(message), "{refused}");
    assert!(open(ReadDialect::Current).is_ok());
}

/// A plan keeps the snapshot it was analyzed at: the changes end there, whatever the table's head is now.
#[test]
fn a_pinned_read_ends_at_its_snapshot() {
    let (o, _, snapshots) = open("cow");
    let at = snapshots[1];
    let read = |version: &VersionSpec, options: &[(&str, &str)]| {
        let provider = o.rt.block_on(ChangesProvider::open(
            Arc::clone(&o.table),
            version,
            ReadDialect::Current,
            &owned(options),
            &Config::new(),
        ));
        let columns = columns(&metadata(&o)).unwrap();
        changes(&session(vec![("t", columns, Arc::new(provider.unwrap()))]))
    };
    let pinned = read(&VersionSpec::Id(at), &[]);
    let id = at.to_string();
    let ended = read(&VersionSpec::Current, &[("end-snapshot-id", &id)]);
    assert_eq!(pinned, ended);
    assert_ne!(pinned, read(&VersionSpec::Current, &[]));
    let request = ReadRequest::default();
    let found = metadata(&o).read_changes(ReadDialect::Current, &request, None);
    let canonical = found.unwrap().canonical;
    assert_eq!(canonical.metadata_table(), Some("changes"));
    assert_eq!(canonical.version(), &Canonical::Current);
}
