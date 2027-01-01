// SPDX-License-Identifier: Apache-2.0
//! What a row-level statement's own condition lets a concurrent commit do (design
//! `0.4-iceberg-merge-on-read` §4, §7 item 4): each statement plans on one state of the table,
//! and the fake catalog moves the table to another just before it takes the statement's first
//! commit. Rows the condition cannot match never conflict; rows it can match do under
//! `serializable`; a changed schema makes the check cover every row.

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use serde_json::{Value, json};

use super::write_tests::{Lake, catalog, fork};
use crate::iceberg_rest::test_server::Server;

/// The write modes of `DELETE`, `UPDATE` and `MERGE`.
const MODES: [&str; 2] = ["copy-on-write", "merge-on-read"];

/// Statements that match part of a file of partition `p = 1` and nothing elsewhere.
const STATEMENTS: [&str; 3] = [
    "DELETE FROM lake.db.t WHERE p = 1 AND id = 1",
    "UPDATE lake.db.t SET q = 7 WHERE p = 1 AND id = 1",
    "MERGE INTO lake.db.t t USING (SELECT 1 AS id) s ON t.p = 1 AND t.id = s.id \
     WHEN MATCHED THEN UPDATE SET q = 7 WHEN NOT MATCHED THEN INSERT (id, p, q) VALUES (s.id, 1, 7)",
];

/// A row the statements' condition matches, and one in another partition.
const INSIDE: &str = "INSERT INTO lake.db.t VALUES (1, 1, 90)";
const OUTSIDE: &str = "INSERT INTO lake.db.t VALUES (1, 2, 90)";

fn int(id: i32, name: &str) -> Value {
    json!({"id": id, "name": name, "required": false, "type": "int"})
}

/// A v2 table `(id int, p int, q int)` partitioned by `p`, without a snapshot, its `DELETE`,
/// `UPDATE` and `MERGE` in `mode` at `isolation`. The partition field has a name of its own: the fake catalog
/// (iceberg-rust's metadata builder) refuses one named as another column, which `swap_names` makes.
fn metadata(location: &str, mode: &str, isolation: &str) -> Value {
    json!({
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 0,
        "last-column-id": 3,
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [int(1, "id"), int(2, "p"), int(3, "q")]
        }],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": [
            {"source-id": 2, "field-id": 1000, "name": "part", "transform": "identity"}
        ]}],
        "last-partition-id": 1000,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {
            "write.delete.mode": mode,
            "write.update.mode": mode,
            "write.merge.mode": mode,
            "write.delete.isolation-level": isolation,
            "write.update.isolation-level": isolation,
            "write.merge.isolation-level": isolation
        },
        "snapshots": []
    })
}

/// A new session on `server`, which plans on what the catalog holds now.
fn session(server: &Server) -> Session {
    super::read_tests::session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    )
}

fn run(server: &Server, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    let s = session(server);
    block_on(async { s.sql(sql).await?.collect().await })
}

/// Adds schema 1 with `fields` and makes it current; no snapshot is made.
fn new_schema(lake: &mut Lake, fields: &[Value]) {
    let m = &mut lake.metadata;
    let schema = json!({"type": "struct", "schema-id": 1, "fields": fields});
    m["schemas"].as_array_mut().unwrap().push(schema);
    m["current-schema-id"] = json!(1);
}

/// `p` and `q` trade names: what was called `p` when the statement was planned is now `q`.
fn swap_names(lake: &mut Lake) {
    new_schema(lake, &[int(1, "id"), int(2, "q"), int(3, "p")]);
}

struct Race {
    _dir: tempfile::TempDir,
    server: Server,
    lake: std::sync::Arc<std::sync::Mutex<Lake>>,
}

impl Race {
    /// Partition `p = 1` holds ids 1 and 2 in one file, partition `p = 2` ids 3 and 4.
    fn new(mode: &str, isolation: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        table.metadata = metadata(&table.location, mode, isolation);
        let (server, lake) = catalog(&table, &[]);
        run(
            &server,
            "INSERT INTO lake.db.t VALUES (1, 1, 10), (2, 1, 20)",
        )
        .unwrap();
        run(
            &server,
            "INSERT INTO lake.db.t VALUES (3, 2, 30), (4, 2, 40)",
        )
        .unwrap();
        Self {
            _dir: dir,
            server,
            lake,
        }
    }

    fn snapshots(&self) -> usize {
        let lake = self.lake.lock().unwrap();
        lake.metadata["snapshots"].as_array().unwrap().len()
    }

    /// Runs `statement` while another writer makes `change` and then runs `insert`: both land
    /// after the statement was planned and before the catalog takes its commit.
    #[expect(
        clippy::unwrap_in_result,
        reason = "a test helper: a setup failure panics, the statement's own error is returned"
    )]
    fn against(
        &self,
        statement: &str,
        change: impl FnOnce(&mut Lake),
        insert: &str,
    ) -> Result<(), KrishivError> {
        let (other, moved) = fork(&self.lake);
        change(&mut moved.lock().unwrap());
        run(&other, insert).unwrap();
        let before = self.snapshots();
        self.lake.lock().unwrap().overtake(&moved.lock().unwrap());
        let result = run(&self.server, statement).map(|_| ());
        assert!(self.lake.lock().unwrap().overtaken(), "{statement}");
        let own = usize::from(result.is_ok());
        assert_eq!(
            self.snapshots(),
            before + 1 + own,
            "{statement}: {result:?}"
        );
        result
    }
}

fn assert_conflict(result: Result<(), KrishivError>, context: &str) {
    let err = result.expect_err(context);
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{context}: {err}"
    );
    assert!(
        err.to_string()
            .contains("Found conflicting files that can contain records matching"),
        "{context}: {err}"
    );
}

/// Every mode with every statement.
fn paths() -> impl Iterator<Item = (&'static str, &'static str)> {
    MODES
        .into_iter()
        .flat_map(|mode| STATEMENTS.into_iter().map(move |s| (mode, s)))
}

/// An append to another partition commits beside the statement at both isolation levels, and the
/// row it added stays.
#[test]
fn an_append_outside_the_condition_never_conflicts() {
    for isolation in ["serializable", "snapshot"] {
        for (mode, statement) in paths() {
            let race = Race::new(mode, isolation);
            race.against(statement, |_| (), OUTSIDE)
                .unwrap_or_else(|e| panic!("{mode} {isolation} {statement}: {e}"));
            let added = run(&race.server, "SELECT id FROM lake.db.t WHERE q = 90").unwrap();
            let added: usize = added.iter().map(arrow_array::RecordBatch::num_rows).sum();
            assert_eq!(added, 1, "{mode} {isolation} {statement}");
        }
    }
}

/// An append of a row the condition matches conflicts under `serializable` only.
#[test]
fn an_append_inside_the_condition_conflicts_under_serializable() {
    for (mode, statement) in paths() {
        let context = format!("{mode} {statement}");
        let race = Race::new(mode, "serializable");
        assert_conflict(race.against(statement, |_| (), INSIDE), &context);
        let race = Race::new(mode, "snapshot");
        race.against(statement, |_| (), INSIDE)
            .unwrap_or_else(|e| panic!("{context}: {e}"));
    }
}

/// The condition's column is matched by id, not by the statement's spelling of its name.
#[test]
fn a_column_in_another_case_checks_the_same_rows() {
    for mode in MODES {
        let statement = "DELETE FROM lake.db.t WHERE P = 1 AND ID = 1";
        let race = Race::new(mode, "serializable");
        race.against(statement, |_| (), OUTSIDE)
            .unwrap_or_else(|e| panic!("{mode}: {e}"));
        let race = Race::new(mode, "serializable");
        assert_conflict(race.against(statement, |_| (), INSIDE), mode);
    }
}

/// Two columns traded names meanwhile: the filter's names no longer mean what they did, so any
/// added file conflicts, here one outside the condition by the old names and by the new.
#[test]
fn a_name_swap_makes_every_added_file_conflict() {
    for (mode, statement) in paths() {
        let race = Race::new(mode, "serializable");
        let result = race.against(statement, swap_names, OUTSIDE);
        assert_conflict(result, &format!("{mode} {statement}"));
    }
}

/// So does any other schema change, here an added column.
#[test]
fn a_schema_change_makes_every_added_file_conflict() {
    for mode in MODES {
        let race = Race::new(mode, "serializable");
        let add_column = |lake: &mut Lake| {
            new_schema(lake, &[int(1, "id"), int(2, "p"), int(3, "q"), int(4, "r")]);
            lake.metadata["last-column-id"] = json!(4);
        };
        let result = race.against(
            STATEMENTS[0],
            add_column,
            "INSERT INTO lake.db.t VALUES (1, 2, 90, 0)",
        );
        assert_conflict(result, mode);
    }
}

/// The names were swapped without a snapshot before the statement was planned, and swapped back
/// while it ran. The read snapshot's own schema equals the head's, so only the schema the
/// statement's names were resolved in tells that they changed.
#[test]
fn a_swap_undone_during_the_statement_conflicts() {
    for mode in MODES {
        let race = Race::new(mode, "serializable");
        swap_names(&mut race.lake.lock().unwrap());
        // The partition column is called `q` when the statement is planned.
        let result = race.against(
            "DELETE FROM lake.db.t WHERE q = 1 AND id = 1",
            |lake| lake.metadata["current-schema-id"] = json!(0),
            OUTSIDE,
        );
        assert_conflict(result, mode);
    }
}

/// A new default partition spec keeps the filter: the added file is judged by its own spec and
/// its column bounds.
#[test]
fn a_partition_spec_change_keeps_the_condition() {
    let unpartition = |lake: &mut Lake| {
        let m = &mut lake.metadata;
        let spec = json!({"spec-id": 1, "fields": []});
        m["partition-specs"].as_array_mut().unwrap().push(spec);
        m["default-spec-id"] = json!(1);
    };
    for mode in MODES {
        let race = Race::new(mode, "serializable");
        race.against(STATEMENTS[0], unpartition, OUTSIDE)
            .unwrap_or_else(|e| panic!("{mode}: {e}"));
        let race = Race::new(mode, "serializable");
        assert_conflict(race.against(STATEMENTS[0], unpartition, INSIDE), mode);
    }
}

/// A condition that reads the table again depends on every row of it.
#[test]
fn a_subquery_over_the_target_checks_every_row() {
    for mode in MODES {
        let race = Race::new(mode, "serializable");
        let result = race.against(
            "DELETE FROM lake.db.t WHERE p = 1 AND id IN (SELECT min(id) FROM lake.db.t)",
            |_| (),
            OUTSIDE,
        );
        assert_conflict(result, mode);
    }
}

/// `NOT MATCHED BY SOURCE` acts on rows the `ON` condition does not match, and a source that reads
/// the target depends on all of it: neither has a condition that bounds what a new row can change.
#[test]
fn a_merge_that_depends_on_every_row_conflicts_with_any_append() {
    let statements = [
        "MERGE INTO lake.db.t t USING (SELECT 1 AS id) s ON t.p = 1 AND t.id = s.id \
         WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN DELETE",
        "MERGE INTO lake.db.t t USING (SELECT id FROM lake.db.t WHERE id = 1) s \
         ON t.p = 1 AND t.id = s.id WHEN MATCHED THEN UPDATE SET q = 7",
    ];
    for mode in MODES {
        for statement in statements {
            let context = format!("{mode} {statement}");
            let race = Race::new(mode, "serializable");
            assert_conflict(race.against(statement, |_| (), OUTSIDE), &context);
            let race = Race::new(mode, "snapshot");
            race.against(statement, |_| (), OUTSIDE)
                .unwrap_or_else(|e| panic!("{context}: {e}"));
        }
    }
}
