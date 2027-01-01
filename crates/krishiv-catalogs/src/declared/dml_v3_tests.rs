// SPDX-License-Identifier: Apache-2.0
//! `UPDATE`, `MERGE`, `DELETE` and `rewrite_data_files` on a declared Iceberg table of format
//! version 3, through SQL: the rows are right, and every row keeps or gets its row id and its
//! last-updated sequence number as the spec's "Row Lineage" says, in both write modes.

use std::collections::BTreeMap;

use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;

use super::dml_tests::{operations, run, writable};
use super::read_tests::rows;
use super::write_tests::catalog;

const MODES: [&str; 2] = ["copy-on-write", "merge-on-read"];

/// Rows 1 and 2 share a file, 3 has its own, 4 and 5 share one: the `INSERT` is the first commit
/// under version 3, which gives the older files their row ids too.
const SETUP: &str = "INSERT INTO lake.db.t VALUES (4L, 'd'), (5L, 'e')";

/// `id` → (`name`, `_row_id`, `_last_updated_sequence_number`).
type Lineage = BTreeMap<i64, (String, i64, i64)>;

/// The table after [`SETUP`] and `statements`, each run with every row-level mode `mode`, and the
/// operations of the statements' commits.
fn after(mode: &str, statements: &[&str]) -> (Lineage, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let mut table = write_table(dir.path()).unwrap();
    table.metadata["format-version"] = 3.into();
    table.metadata["next-row-id"] = 0.into();
    for op in ["delete", "update", "merge"] {
        table.metadata["properties"][format!("write.{op}.mode")] = mode.into();
    }
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, SETUP).unwrap();
    for sql in statements {
        run(&s, sql).unwrap_or_else(|e| panic!("{mode}: {sql}: {e}"));
    }
    let commits = operations(&server).split_off(1);
    (lineage(&s), commits)
}

/// A query does not offer the lineage columns, and an `UPDATE` checks its values against what a
/// query offers; the target of a `MERGE` has them, so one writes them into `name`. It reads the
/// table as the statements before it left it.
fn lineage(s: &Session) -> Lineage {
    run(
        s,
        "MERGE INTO lake.db.t t USING (SELECT id FROM lake.db.t) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = concat_ws('|', t.name, coalesce(t._row_id, -1L), \
         coalesce(t._last_updated_sequence_number, -1L))",
    )
    .unwrap();
    let all = rows(s, "SELECT id, name FROM lake.db.t");
    let count = all.len();
    let lineage: Lineage = all
        .into_iter()
        .map(|(id, text)| {
            let parts: Vec<&str> = text.split('|').collect();
            let [name, row_id, sequence] = parts[..] else {
                panic!("{text}")
            };
            let row = (
                name.to_owned(),
                row_id.parse().unwrap(),
                sequence.parse().unwrap(),
            );
            (id, row)
        })
        .collect();
    assert_eq!(lineage.len(), count, "an id twice");
    lineage
}

/// Checks `got` against `before`: a row in `changed` has its new name, its old row id and a later
/// sequence number; one in `inserted` a row id no row had; every other row of `kept` is as it was;
/// and there are no more rows.
fn check(
    what: &str,
    before: &Lineage,
    got: &Lineage,
    kept: &[i64],
    changed: &[(i64, &str)],
    inserted: &[(i64, &str)],
) {
    let newest = before.values().map(|r| r.2).max().unwrap();
    let highest = before.values().map(|r| r.1).max().unwrap();
    assert_eq!(
        got.len(),
        kept.len() + changed.len() + inserted.len(),
        "{what}: {got:?}"
    );
    for id in kept {
        assert_eq!(got[id], before[id], "{what}: row {id} only moved");
    }
    for (id, name) in changed {
        assert_eq!(got[id].0, *name, "{what}: row {id}");
        assert_eq!(got[id].1, before[id].1, "{what}: row {id} keeps its row id");
        assert!(got[id].2 > newest, "{what}: row {id}: {:?}", got[id]);
    }
    for (id, name) in inserted {
        assert_eq!(got[id].0, *name, "{what}: row {id}");
        assert!(got[id].1 > highest, "{what}: row {id}: {:?}", got[id]);
        assert!(got[id].2 > newest, "{what}: row {id}: {:?}", got[id]);
    }
    let ids: std::collections::BTreeSet<i64> = got.values().map(|r| r.1).collect();
    assert_eq!(ids.len(), got.len(), "{what}: a row id twice: {got:?}");
}

#[test]
fn an_update_keeps_row_ids_in_both_modes() {
    for mode in MODES {
        let (before, _) = after(mode, &[]);
        assert!(before.values().all(|r| r.1 >= 0 && r.2 > 0), "{before:?}");
        let (got, commits) = after(
            mode,
            &["UPDATE lake.db.t SET name = 'x' WHERE id IN (1, 4)"],
        );
        check(mode, &before, &got, &[2, 3, 5], &[(1, "x"), (4, "x")], &[]);
        assert_eq!(commits, ["overwrite"], "{mode}");
    }
}

/// A second statement reads the lineage the first one wrote.
#[test]
fn a_later_update_keeps_what_an_earlier_one_wrote() {
    let first = "UPDATE lake.db.t SET name = 'x' WHERE id = 1";
    for mode in MODES {
        let (before, _) = after(mode, &[first]);
        let (got, _) = after(
            mode,
            &[first, "UPDATE lake.db.t SET name = 'y' WHERE id = 2"],
        );
        check(mode, &before, &got, &[1, 3, 4, 5], &[(2, "y")], &[]);
    }
}

#[test]
fn a_delete_keeps_the_lineage_of_the_rows_left() {
    for mode in MODES {
        let (before, _) = after(mode, &[]);
        let (got, _) = after(mode, &["DELETE FROM lake.db.t WHERE id IN (1, 5)"]);
        check(mode, &before, &got, &[2, 3, 4], &[], &[]);
    }
}

#[test]
fn a_merge_keeps_row_ids_in_both_modes() {
    let source = "MERGE INTO lake.db.t t USING \
                  (SELECT * FROM VALUES (1L, 'x'), (4L, 'y'), (9L, 'z') AS v(id, name)) s \
                  ON t.id = s.id";
    for mode in MODES {
        let (before, _) = after(mode, &[]);
        let all = format!(
            "{source} WHEN MATCHED AND s.id = 1 THEN UPDATE SET * WHEN MATCHED THEN DELETE \
             WHEN NOT MATCHED THEN INSERT *"
        );
        let (got, commits) = after(mode, &[&all]);
        check(mode, &before, &got, &[2, 3, 5], &[(1, "x")], &[(9, "z")]);
        assert_eq!(commits, ["overwrite"], "{mode}");

        let by_source = format!(
            "{source} WHEN MATCHED AND s.id = 4 THEN UPDATE SET name = concat(t.name, s.name) \
             WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN UPDATE SET name = 'gone' \
             WHEN NOT MATCHED BY SOURCE AND t.id = 3 THEN DELETE"
        );
        let (got, _) = after(mode, &[&by_source]);
        check(mode, &before, &got, &[1, 5], &[(2, "gone"), (4, "dy")], &[]);
    }
}

/// An insert-only `MERGE` is an append, whose rows take their row ids as an `INSERT`'s do.
#[test]
fn an_insert_only_merge_appends_with_new_row_ids() {
    for mode in MODES {
        let (before, _) = after(mode, &[]);
        let (got, commits) = after(
            mode,
            &["MERGE INTO lake.db.t t \
               USING (SELECT * FROM VALUES (1L, 'x'), (8L, 'h'), (9L, 'i') AS v(id, name)) s \
               ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"],
        );
        let inserted = [(8, "h"), (9, "i")];
        check(mode, &before, &got, &[1, 2, 3, 4, 5], &[], &inserted);
        assert_eq!(commits, ["append"], "{mode}");
    }
}

/// A compaction moves every row and changes none, sorted or not.
#[test]
fn a_compaction_keeps_row_lineage() {
    let (before, _) = after("copy-on-write", &[]);
    for order in ["", "strategy => 'sort', sort_order => 'name DESC', "] {
        let call = format!(
            "CALL lake.system.rewrite_data_files(table => 'db.t', {order}\
             options => map('rewrite-all', 'true'))"
        );
        let (got, commits) = after("copy-on-write", &[&call]);
        check(&call, &before, &got, &[1, 2, 3, 4, 5], &[], &[]);
        assert_eq!(commits, ["replace"], "{call}");
    }
}
