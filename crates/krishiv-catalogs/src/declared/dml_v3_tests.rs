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
type Row = (i64, (String, i64, i64));

/// The table after [`SETUP`] and `statements`, each run with every row-level mode `mode`, and the
/// operations of the statements' commits.
fn after(mode: &str, statements: &[&str]) -> (Lineage, Vec<String>) {
    let (rows, commits) = rows_after(mode, statements);
    let count = rows.len();
    let lineage: Lineage = rows.into_iter().collect();
    assert_eq!(lineage.len(), count, "an id twice");
    (lineage, commits)
}

/// [`after`] for a table that may hold an `id` twice.
fn rows_after(mode: &str, statements: &[&str]) -> (Vec<Row>, Vec<String>) {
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
fn lineage(s: &Session) -> Vec<Row> {
    run(
        s,
        "MERGE INTO lake.db.t t USING (SELECT DISTINCT id FROM lake.db.t) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = concat_ws('|', t.name, coalesce(t._row_id, -1L), \
         coalesce(t._last_updated_sequence_number, -1L))",
    )
    .unwrap();
    rows(s, "SELECT id, name FROM lake.db.t")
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
        .collect()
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

/// Without a `MATCHED` clause Spark writes a row that two source rows match twice in
/// copy-on-write mode and once in merge-on-read mode (`iceberg-oracle/merge.json`,
/// `by_source_only` and `by_source_and_insert`). One copy is the old row, the other a new one.
#[test]
fn a_row_a_merge_repeats_keeps_its_row_id_once() {
    for clauses in [
        "WHEN NOT MATCHED BY SOURCE AND t.id = 1 THEN UPDATE SET name = 'gone'",
        "WHEN NOT MATCHED THEN INSERT * \
         WHEN NOT MATCHED BY SOURCE AND t.id = 1 THEN UPDATE SET name = 'gone'",
    ] {
        let merge = format!(
            "MERGE INTO lake.db.t t \
             USING (SELECT * FROM VALUES (2L, 'q'), (2L, 'r'), (2L, 's') AS v(id, name)) s \
             ON t.id = s.id {clauses}"
        );
        for (mode, copies) in [(MODES[0], 3), (MODES[1], 1)] {
            let (before, _) = after(mode, &[]);
            let (mut got, _) = rows_after(mode, &[&merge]);
            got.sort_by_key(|(id, row)| (*id, row.1));
            let (twos, rest): (Vec<Row>, Vec<Row>) = got.into_iter().partition(|r| r.0 == 2);
            let what = format!("{mode} {clauses}");
            assert_eq!(twos.len(), copies, "{what}: {twos:?}");
            assert_eq!(twos[0].1, before[&2], "{what}");
            let newest = before.values().map(|r| r.2).max().unwrap();
            let mut ids: std::collections::BTreeSet<i64> = before.values().map(|r| r.1).collect();
            for (_, (name, row_id, sequence)) in &twos[1..] {
                assert_eq!(*name, before[&2].0, "{what}");
                assert!(ids.insert(*row_id), "{what}: a row id twice: {twos:?}");
                assert!(*sequence > newest, "{what}: {twos:?}");
            }
            let others = rest.len();
            let mut rest: Lineage = rest.into_iter().collect();
            assert_eq!(rest.len(), others, "{what}: another id twice");
            rest.insert(2, twos[0].1.clone());
            check(&what, &before, &rest, &[2, 3, 4, 5], &[(1, "gone")], &[]);
        }
    }
}

/// A `NOT MATCHED BY SOURCE` clause reads the target alone, so a lineage column without a
/// qualifier is the target's, also when the source has a column of that name.
#[test]
fn a_by_source_clause_reads_the_targets_lineage_columns() {
    for mode in MODES {
        let (before, _) = after(mode, &[]);
        let row_id = before[&2].1;
        let (got, _) = after(
            mode,
            &[&format!(
                "MERGE INTO lake.db.t t USING (SELECT 1L AS id, 100L AS _row_id, \
                 100L AS _last_updated_sequence_number) s ON t.id = s.id \
                 WHEN NOT MATCHED BY SOURCE AND _row_id = {row_id} \
                 AND _last_updated_sequence_number < 100 THEN UPDATE SET name = 'gone'"
            )],
        );
        check(mode, &before, &got, &[1, 3, 4, 5], &[(2, "gone")], &[]);
    }
}

/// So is one named as the target's alias.
#[test]
fn a_by_source_clause_reads_a_column_named_as_the_alias() {
    for mode in MODES {
        let (before, _) = after(mode, &[]);
        let row_id = before[&2].1;
        let (got, _) = after(
            mode,
            &[&format!(
                "MERGE INTO lake.db.t _row_id USING (SELECT 1L AS id, 100L AS _row_id) s \
                 ON _row_id.id = s.id WHEN NOT MATCHED BY SOURCE AND _row_id = {row_id} \
                 AND _row_id._row_id = {row_id} THEN UPDATE SET name = 'gone'"
            )],
        );
        check(mode, &before, &got, &[1, 3, 4, 5], &[(2, "gone")], &[]);
    }
}

/// The lineage columns are metadata columns, so a statement may name one as a target and the
/// assignment is dropped (a Spark 4.1.0 + Iceberg 1.12.0 run, both modes): the row counts as
/// updated, and an inserted one gets its own row id. The value is still resolved.
#[test]
fn an_assignment_of_a_lineage_column_is_dropped() {
    let merge = |id: i64, clause: &str| {
        format!(
            "MERGE INTO lake.db.t t USING (SELECT {id}L AS id, 'new' AS name) s ON t.id = s.id \
             WHEN {clause}"
        )
    };
    for mode in MODES {
        let (before, _) = after(mode, &[]);
        let old = before[&2].0.as_str();
        for column in ["_row_id", "_last_updated_sequence_number", "_ROW_ID"] {
            for (sql, name) in [
                (
                    format!("UPDATE lake.db.t SET {column} = 123L WHERE id = 2"),
                    old,
                ),
                (
                    format!("UPDATE lake.db.t SET name = 'new', {column} = 123L WHERE id = 2"),
                    "new",
                ),
                (
                    merge(2, &format!("MATCHED THEN UPDATE SET {column} = 123L")),
                    old,
                ),
                (
                    merge(
                        2,
                        &format!("MATCHED THEN UPDATE SET name = s.name, t.{column} = 123L"),
                    ),
                    "new",
                ),
            ] {
                let (got, _) = after(mode, &[&sql]);
                let what = format!("{mode}: {sql}");
                check(&what, &before, &got, &[1, 3, 4, 5], &[(2, name)], &[]);
            }
            let insert = merge(
                9,
                &format!(
                    "NOT MATCHED THEN INSERT (id, name, {column}) VALUES (s.id, s.name, 123L)"
                ),
            );
            let (got, _) = after(mode, &[&insert]);
            let what = format!("{mode}: {insert}");
            check(&what, &before, &got, &[1, 2, 3, 4, 5], &[], &[(9, "new")]);
        }
    }
}

/// `DEFAULT`, a value of another type and a column set twice are no error for a dropped
/// assignment (the same run). `MERGE` takes no `DEFAULT` on a declared catalog's table at all yet.
#[test]
fn a_dropped_assignment_is_not_checked_against_the_column() {
    const MERGE: &str = "MERGE INTO lake.db.t t USING (SELECT 2L AS id) s ON t.id = s.id \
                         WHEN MATCHED THEN UPDATE SET";
    let mode = MODES[0];
    let (before, _) = after(mode, &[]);
    let old = before[&2].0.as_str();
    for set in [
        "_row_id = DEFAULT",
        "_row_id = 'abc'",
        "_row_id = 1L, _ROW_ID = 2L",
    ] {
        for sql in [
            format!("UPDATE lake.db.t SET {set} WHERE id = 2"),
            format!("{MERGE} {set}"),
        ] {
            if sql.starts_with("MERGE") && set.contains("DEFAULT") {
                continue;
            }
            let (got, _) = after(mode, &[&sql]);
            check(&sql, &before, &got, &[1, 3, 4, 5], &[(2, old)], &[]);
        }
    }
}

/// A dropped assignment's value and qualifier must still resolve, and a table without row lineage
/// (format version 2) has no such column. The error names what did not resolve.
#[test]
fn a_lineage_target_needs_names_that_resolve_and_a_v3_table() {
    for (version, set, missing) in [
        (3, "_row_id = nope", "nope"),
        (3, "name = nope", "nope"),
        (3, "x._row_id = 123L", "x"),
        (2, "_row_id = 123L", "_row_id"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        table.metadata["format-version"] = version.into();
        if version == 3 {
            table.metadata["next-row-id"] = 0.into();
        }
        let (server, _lake) = catalog(&table, &[]);
        let s = writable(&server);
        for sql in [
            format!("UPDATE lake.db.t SET {set} WHERE id = 2"),
            format!(
                "MERGE INTO lake.db.t t USING (SELECT 2L AS id) s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET {set}"
            ),
        ] {
            let e = run(&s, &sql).unwrap_err().to_string();
            let what = format!("v{version}: {sql}: {e}");
            assert!(e.contains("UNRESOLVED_COLUMN"), "{what}");
            assert!(e.contains(&format!("with name `{missing}")), "{what}");
            // The suggestions of a `MERGE` still list the scan's internal columns.
            assert!(
                sql.starts_with("MERGE") || !e.contains("_krishiv_row"),
                "{what}"
            );
        }
        assert_eq!(operations(&server).len(), 0, "v{version}");
    }
}

/// The qualifier and the lineage column follow `spark.sql.caseSensitive`, as every other name does.
/// Spark was not asked about `_ROW_ID` under the case-sensitive rule.
#[test]
fn a_lineage_target_follows_the_case_rule() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = write_table(dir.path()).unwrap();
    table.metadata["format-version"] = 3.into();
    table.metadata["next-row-id"] = 0.into();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, "SET spark.sql.caseSensitive=true").unwrap();
    for target in ["A._row_id", "_ROW_ID", "a._ROW_ID"] {
        let sql = format!("UPDATE lake.db.t AS a SET {target} = 123L WHERE id = 2");
        let e = run(&s, &sql).unwrap_err().to_string();
        assert!(e.contains("UNRESOLVED_COLUMN"), "{sql}: {e}");
    }
    assert_eq!(operations(&server).len(), 0);
    run(
        &s,
        "UPDATE lake.db.t AS a SET a._row_id = 123L WHERE id = 2",
    )
    .unwrap();
    run(&s, "SET spark.sql.caseSensitive=false").unwrap();
    run(
        &s,
        "UPDATE lake.db.t AS a SET A._ROW_ID = 123L WHERE id = 2",
    )
    .unwrap();
    assert_eq!(operations(&server).len(), 2);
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
