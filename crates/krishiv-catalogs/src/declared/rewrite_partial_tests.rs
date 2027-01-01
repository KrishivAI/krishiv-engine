// SPDX-License-Identifier: Apache-2.0
//! `rewrite_data_files` with partial progress and with `remove-dangling-deletes`, against what Spark 4.1.4 with Iceberg 1.12.0 did
//! (`tests/fixtures/iceberg-1.12.0/w2a_goldens.json`).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::{live_files, write_table};
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use serde_json::{Value, json};

use super::write_tests::{Lake, catalog};
use crate::iceberg_rest::test_server::Server;

/// The summary counts of a commit that do not depend on file sizes.
pub(super) const COUNTS: [&str; 14] = [
    "added-data-files",
    "deleted-data-files",
    "added-records",
    "deleted-records",
    "total-data-files",
    "total-records",
    "total-delete-files",
    "total-position-deletes",
    "total-equality-deletes",
    "removed-delete-files",
    "removed-position-delete-files",
    "removed-position-deletes",
    "removed-equality-delete-files",
    "removed-equality-deletes",
];

fn golden(case: &str) -> Value {
    golden_of("partial_progress", case)
}

pub(super) fn golden_of(section: &str, case: &str) -> Value {
    let all: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/iceberg-1.12.0/w2a_goldens.json"
    ))
    .unwrap();
    let case = &all[section][case];
    assert!(case.is_object(), "no such golden");
    case.clone()
}

/// A table `(id int, p int)` partitioned by `p`, without a snapshot.
fn metadata(location: &str) -> Value {
    let field =
        |id: i32, name: &str| json!({"id": id, "name": name, "required": false, "type": "int"});
    json!({
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 0,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [field(1, "id"), field(2, "p")]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": [
            {"source-id": 2, "field-id": 1000, "name": "p", "transform": "identity"}
        ]}],
        "last-partition-id": 1000,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"write.delete.mode": "merge-on-read"},
        "snapshots": []
    })
}

pub(super) struct Table {
    _dir: tempfile::TempDir,
    _server: Server,
    pub(super) lake: Arc<Mutex<Lake>>,
    pub(super) s: Session,
    /// Snapshots made before the calls under test.
    pub(super) before: usize,
    /// The rows before the calls under test.
    seeded: Vec<(i32, i32)>,
}

impl Table {
    /// `partitions` partitions of `files` files with one row each.
    fn new(partitions: i32, files: i32) -> Self {
        let inserts: Vec<_> = (0..partitions)
            .flat_map(|p| (0..files).map(move |f| (p * files + f, p)))
            .map(|(id, p)| format!("INSERT INTO lake.db.t VALUES ({id}, {p})"))
            .collect();
        Self::after(&inserts)
    }

    /// The table after `statements`.
    pub(super) fn after(statements: &[impl AsRef<str>]) -> Self {
        Self::declared_with(&[], statements)
    }

    /// The table after `statements`, in a catalog declared with `options` too.
    pub(super) fn declared_with(options: &[(&str, &str)], statements: &[impl AsRef<str>]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        table.metadata = metadata(&table.location);
        let (server, lake) = catalog(&table, &[]);
        let s = super::read_tests::session_with(
            DeclMode::Embedded,
            &[
                &[
                    ("krishiv.catalog.lake.type", "iceberg-rest"),
                    ("krishiv.catalog.lake.uri", server.base.as_str()),
                    ("krishiv.catalog.lake.storage", "allowed-prefixes"),
                    ("krishiv.catalog.lake.option.write", "true"),
                ],
                options,
            ]
            .concat(),
            &[],
        );
        for statement in statements {
            sql(&s, statement.as_ref()).unwrap();
            sql(&s, "REFRESH TABLE lake.db.t").unwrap();
        }
        let mut t = Self {
            _dir: dir,
            _server: server,
            lake,
            s,
            before: 0,
            seeded: Vec::new(),
        };
        t.before = t.snapshots().len();
        t.seeded = t.rows();
        t
    }

    /// The snapshots in commit order: the metadata lists them in no particular order (the
    /// `iceberg` crate keeps them in a hash map), and each commit takes the next sequence number.
    pub(super) fn snapshots(&self) -> Vec<Value> {
        let lake = self.lake.lock().unwrap();
        let mut snapshots = lake.metadata["snapshots"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        snapshots.sort_by_key(|s| s["sequence-number"].as_i64().unwrap());
        snapshots
    }

    /// The operation and size-free counts of every commit under test.
    fn commits(&self) -> Vec<BTreeMap<String, String>> {
        counts(
            self.snapshots()
                .iter()
                .skip(self.before)
                .map(|s| (&s["summary"]["operation"], &s["summary"])),
        )
    }

    pub(super) fn live(&self) -> usize {
        live_files(&self.lake.lock().unwrap().metadata)
            .unwrap()
            .len()
    }

    /// The rows in `id` order; no value is NULL.
    fn rows(&self) -> Vec<(i32, i32)> {
        use arrow_array::Array as _;
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int32Type;
        sql(&self.s, "SELECT id, p FROM lake.db.t ORDER BY id")
            .unwrap()
            .iter()
            .flat_map(|batch| {
                let ids = batch.column(0).as_primitive::<Int32Type>();
                let ps = batch.column(1).as_primitive::<Int32Type>();
                assert_eq!(
                    (ids.null_count(), ps.null_count()),
                    (0, 0),
                    "a value is lost"
                );
                ids.values()
                    .iter()
                    .copied()
                    .zip(ps.values().iter().copied())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn rewrite(&self, options: &[(&str, &str)]) -> Result<BTreeMap<String, i64>, KrishivError> {
        self.rewrite_where(options, None)
    }

    pub(super) fn rewrite_where(
        &self,
        options: &[(&str, &str)],
        filter: Option<&str>,
    ) -> Result<BTreeMap<String, i64>, KrishivError> {
        use arrow_array::cast::AsArray;
        let options: Vec<_> = options
            .iter()
            .map(|(k, v)| format!("'{k}', '{v}'"))
            .collect();
        let batches = sql(
            &self.s,
            &format!(
                "CALL lake.system.rewrite_data_files(table => 'db.t', options => map({}){})",
                options.join(", "),
                filter.map_or_else(String::new, |f| format!(", where => '{f}'"))
            ),
        )?;
        let batch = batches.iter().find(|b| b.num_rows() > 0).unwrap();
        let schema = batch.schema();
        Ok(schema
            .fields()
            .iter()
            .zip(batch.columns())
            .map(|(f, c)| {
                (
                    f.name().clone(),
                    c.as_primitive::<arrow_array::types::Int64Type>().value(0),
                )
            })
            .collect())
    }
}

pub(super) fn sql(s: &Session, text: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(text).await?.collect().await })
}

fn counts<'a>(
    commits: impl Iterator<Item = (&'a Value, &'a Value)>,
) -> Vec<BTreeMap<String, String>> {
    commits
        .map(|(operation, summary)| {
            let mut out = BTreeMap::from([("operation".to_owned(), text(operation))]);
            for key in COUNTS {
                if !summary[key].is_null() {
                    out.insert(key.to_owned(), text(&summary[key]));
                }
            }
            out
        })
        .collect()
}

pub(super) fn text(v: &Value) -> String {
    v.as_str().map_or_else(|| v.to_string(), str::to_owned)
}

/// The same commits, in the same order, and as many live files as the golden has.
fn assert_commits(table: &Table, golden: &Value) {
    let expected = golden["snapshots_added"].as_array().unwrap();
    assert_eq!(
        table.commits(),
        counts(expected.iter().map(|s| (&s["operation"], &s["summary"])))
    );
    if let Some(live) = golden["live_files"].as_array() {
        // Content 0 is a data file; the summaries count the delete files.
        let data = live
            .iter()
            .filter(|f| f["content"].as_i64().unwrap_or(0) == 0);
        assert_eq!(table.live(), data.count());
    }
}

/// The golden's result row, but for the byte count (file sizes differ between writers).
fn assert_row(row: &BTreeMap<String, i64>, golden: &Value) {
    let expected = golden["row"][0].as_object().unwrap();
    assert_eq!(row.len(), expected.len());
    for (name, value) in expected
        .iter()
        .filter(|(n, _)| *n != "rewritten_bytes_count")
    {
        assert_eq!(row.get(name).copied(), value.as_i64(), "{name}");
    }
}

pub(super) fn assert_error(result: Result<BTreeMap<String, i64>, KrishivError>, golden: &Value) {
    let error = result.unwrap_err().to_string();
    let message = golden["error"]["message"].as_str().unwrap();
    assert!(error.contains(message), "{error}\nexpected: {message}");
}

const ENABLED: (&str, &str) = ("partial-progress.enabled", "true");
const MAX_COMMITS: &str = "partial-progress.max-commits";
const MAX_FAILED: &str = "partial-progress.max-failed-commits";
const MIN_FILES: (&str, &str) = ("min-input-files", "2");
/// One group at a time, so that the commits come in plan order.
const SERIAL: (&str, &str) = ("max-concurrent-file-group-rewrites", "1");

#[test]
fn groups_are_committed_in_batches() {
    for (case, partitions, files, max_commits) in [
        ("max_commits_2_of_4_groups", 4, 3, "2"),
        ("max_commits_10_of_3_groups", 3, 3, "10"),
        ("five_groups_max_commits_4", 5, 2, "4"),
    ] {
        let golden = golden(case);
        let table = Table::new(partitions, files);
        let row = table
            .rewrite(&[ENABLED, (MAX_COMMITS, max_commits), MIN_FILES, SERIAL])
            .unwrap();
        assert_row(&row, &golden);
        assert_commits(&table, &golden);
        assert_eq!(table.rows(), table.seeded, "{case}");
    }
}

/// The groups finish in any order; the counts do not depend on it.
#[test]
fn concurrent_groups_commit_the_same_counts() {
    let golden = golden("max_commits_2_of_4_groups");
    let table = Table::new(4, 3);
    let row = table
        .rewrite(&[ENABLED, (MAX_COMMITS, "2"), MIN_FILES])
        .unwrap();
    assert_row(&row, &golden);
    assert_commits(&table, &golden);
    assert_eq!(table.rows(), table.seeded);
}

#[test]
fn without_partial_progress_all_groups_are_one_commit() {
    let table = Table::new(4, 3);
    let row = table.rewrite(&[MIN_FILES]).unwrap();
    assert_eq!(row["rewritten_data_files_count"], 12);
    assert_eq!(row["added_data_files_count"], 4);
    assert_eq!(table.commits().len(), 1);
    assert_eq!(table.live(), 4);
    assert_eq!(table.rows(), table.seeded);
}

/// Fewer commits than allowed count as failed ones; what was committed stays.
#[test]
fn too_many_failed_commits_fail_after_committing() {
    for (case, partitions, files, options) in [
        (
            "max_failed_commits_negative",
            1,
            3,
            &[(MAX_FAILED, "-1")][..],
        ),
        (
            "five_groups_max_commits_4_max_failed_0",
            5,
            2,
            &[(MAX_COMMITS, "4"), (MAX_FAILED, "0")],
        ),
    ] {
        let golden = golden(case);
        let table = Table::new(partitions, files);
        let options = [&[ENABLED, MIN_FILES, SERIAL], options].concat();
        assert_error(table.rewrite(&options), &golden);
        assert_commits(&table, &golden);
        assert_eq!(table.rows(), table.seeded, "{case}");
    }
}

#[test]
fn bad_options_commit_nothing() {
    for (case, options) in [
        ("max_commits_0", &[ENABLED, (MAX_COMMITS, "0")][..]),
        (
            "concurrency_0",
            &[("max-concurrent-file-group-rewrites", "0")],
        ),
    ] {
        let table = Table::new(1, 3);
        assert_error(table.rewrite(options), &golden(case));
        assert_eq!(table.commits().len(), 0, "{case}");
        assert_eq!(table.live(), 3, "{case}");
    }
}

#[test]
fn max_commits_is_not_checked_without_partial_progress() {
    let golden = golden("max_commits_0_without_enabled");
    let table = Table::new(1, 3);
    assert_row(&table.rewrite(&[(MAX_COMMITS, "0")]).unwrap(), &golden);
    assert_commits(&table, &golden);
}

const DANGLING: &str = "remove-dangling-deletes";

/// A delete file that applies to no data file after the rewrite goes in a commit of its own, also
/// when no group is rewritten.
#[test]
fn dangling_position_deletes_are_removed_on_request() {
    let other_partition = "INSERT INTO lake.db.t VALUES (100, 1), (101, 1)";
    let first = "INSERT INTO lake.db.t VALUES (1, 0), (2, 0), (3, 0)";
    let delete = "DELETE FROM lake.db.t WHERE id = 1";
    let last = "INSERT INTO lake.db.t VALUES (4, 0), (5, 0)";
    let all = [other_partition, first, delete, last];
    for (case, statements, flag, ids) in [
        ("pos_true", &all[..], "true", 6),
        ("pos_false", &all[..], "false", 6),
        // The rewrite's own commit drops a delete file older than every data file left.
        ("older_deletes_dropped_by_the_rewrite", &all[1..], "true", 4),
    ] {
        let golden = golden_of("remove_dangling_deletes", case);
        let mut table = Table::after(statements);
        let options = [
            ("min-input-files", "1"),
            ("delete-file-threshold", "1"),
            (DANGLING, flag),
        ];
        let row = table.rewrite_where(&options, Some("id < 4")).unwrap();
        assert_row(&row, &golden);
        assert_commits(&table, &golden);
        assert_eq!(table.seeded.len(), ids, "{case}");
        assert_eq!(table.rows(), table.seeded, "{case}");

        if case == "pos_false" {
            let golden = golden_of("remove_dangling_deletes", "no_groups");
            table.before = table.snapshots().len();
            let row = table.rewrite(&[(DANGLING, "true")]).unwrap();
            assert_row(&row, &golden);
            assert_commits(&table, &golden);
            assert_eq!(table.rows(), table.seeded, "no_groups");
        }
    }
}
