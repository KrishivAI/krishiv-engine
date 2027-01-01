// SPDX-License-Identifier: Apache-2.0
//! Reads of and writes to a table whose catalog answers `loadTable` with `read-restrictions` (I7): what a session
//! shows of it, and what it refuses.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Float32Array, Float64Array, Int64Array, RecordBatch};
use krishiv_common::error::ErrorClass;
use krishiv_connectors_iceberg::testing::{write_batch, write_table};
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;

use super::read_tests::{body, catalog, pairs, rows, run, session, session_with};
use crate::iceberg_rest::test_server::Server;

/// Rows with `id > 1` only, and `name` as a fixed value.
const RESTRICTED: &str = r#", "read-restrictions": {
    "required-column-projections": [{"field-id": 2, "action": "mask-to-fixed-value"}],
    "required-row-filter": {"type": "gt", "left": {"type": "reference", "id": 1}, "right": 1}
}"#;

/// `db.t` (`(1, 'a'), (2, 'b'), (3, 'c')`) under `restrictions`.
fn restricted(dir: &std::path::Path, restrictions: &str) -> Server {
    catalog(body(&write_table(dir).unwrap(), "{}", restrictions))
}

fn writable(server: &Server) -> Session {
    session_with(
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

fn number(s: &Session, sql: &str) -> i64 {
    let batches = run(s, sql).unwrap();
    let batch = batches.iter().find(|b| b.num_rows() > 0).unwrap();
    batch.column(0).as_primitive::<Int64Type>().value(0)
}

fn text(s: &Session, sql: &str) -> String {
    let mut out = String::new();
    for b in run(s, sql).unwrap() {
        for column in b.columns() {
            for i in 0..b.num_rows() {
                let view = column.as_string_view_opt().map(|v| v.value(i));
                let plain = column.as_string_opt::<i32>().map(|v| v.value(i));
                out.push_str(view.or(plain).unwrap_or_default());
                out.push('\n');
            }
        }
    }
    out
}

#[test]
fn a_restricted_table_shows_only_its_filtered_and_masked_rows() {
    let dir = tempfile::tempdir().unwrap();
    let server = restricted(dir.path(), RESTRICTED);
    let s = session(&server, None);
    let seen = pairs(&[(2, "XXXXXXXX"), (3, "XXXXXXXX")]);
    assert_eq!(rows(&s, "SELECT id, name FROM lake.db.t"), seen);
    assert_eq!(rows(&s, "SELECT * FROM lake.db.t AS x"), seen);
    // Neither metadata nor file statistics answer for the rows that are filtered out.
    assert_eq!(number(&s, "SELECT count(*) FROM lake.db.t"), 2);
    assert_eq!(number(&s, "SELECT min(id) FROM lake.db.t"), 2);
    // A condition of the query sees the masked value, not the stored one.
    assert_eq!(
        number(&s, "SELECT count(*) FROM lake.db.t WHERE name = 'b'"),
        0
    );
    assert_eq!(number(&s, "SELECT count(*) FROM lake.db.t WHERE id = 1"), 0);
    // Through a view, a common table expression and a cached copy.
    run(
        &s,
        "CREATE TEMPORARY VIEW v AS SELECT id, name FROM lake.db.t",
    )
    .unwrap();
    assert_eq!(rows(&s, "SELECT * FROM v"), seen);
    assert_eq!(
        rows(&s, "WITH c AS (SELECT * FROM lake.db.t) SELECT * FROM c"),
        seen
    );
    run(&s, "CACHE TABLE v").unwrap();
    assert_eq!(rows(&s, "SELECT * FROM v"), seen);
}

#[test]
fn time_travel_reads_under_the_restrictions() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", RESTRICTED));
    let s = session(&server, None);
    // The first snapshot holds ids 1 and 2.
    assert_eq!(
        rows(
            &s,
            &format!(
                "SELECT id, name FROM lake.db.t VERSION AS OF {}",
                table.snapshots[0]
            )
        ),
        pairs(&[(2, "XXXXXXXX")])
    );
}

#[test]
fn a_filter_that_is_always_false_shows_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let server = restricted(
        dir.path(),
        r#", "read-restrictions": {"required-row-filter": false}"#,
    );
    let s = session(&server, None);
    assert_eq!(rows(&s, "SELECT id, name FROM lake.db.t"), pairs(&[]));
    assert_eq!(number(&s, "SELECT count(*) FROM lake.db.t"), 0);
}

/// `id` is required, so it cannot be null; field 9 is no column of the table.
#[test]
fn restrictions_that_do_not_fit_the_table_refuse_the_read() {
    for projection in [
        r#"{"field-id": 1, "action": "replace-with-null"}"#,
        r#"{"field-id": 1, "action": "mask-alphanum"}"#,
        r#"{"field-id": 9, "action": "mask-alphanum"}"#,
        r#"{"field-id": 2, "action": "mask-everything"}"#,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let server = restricted(
            dir.path(),
            &format!(r#", "read-restrictions": {{"required-column-projections": [{projection}]}}"#),
        );
        let e = run(&session(&server, None), "SELECT id FROM lake.db.t").unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogTableUnsupported,
            "{projection}: {e}"
        );
        assert!(
            e.to_string().contains("an Iceberg REST column projection"),
            "{projection}: {e}"
        );
    }
}

#[test]
fn explain_and_describe_show_no_filter_or_mask() {
    let dir = tempfile::tempdir().unwrap();
    // A constant no other part of the output can hold.
    let server = restricted(
        dir.path(),
        r#", "read-restrictions": {"required-row-filter":
            {"type": "not-eq", "left": {"type": "reference", "id": 2}, "right": "canary-7391"}}"#,
    );
    let s = session(&server, None);
    for sql in [
        "EXPLAIN SELECT * FROM lake.db.t",
        "EXPLAIN EXTENDED SELECT * FROM lake.db.t",
        "EXPLAIN FORMATTED SELECT * FROM lake.db.t",
        "EXPLAIN COST SELECT * FROM lake.db.t",
    ] {
        let out = text(&s, sql);
        assert!(!out.trim().is_empty(), "{sql}");
        assert!(!out.contains("canary-7391"), "{sql}:\n{out}");
    }
    // `DESCRIBE` of a declared catalog's table is not supported yet; its refusal is as silent.
    let e = run(&s, "DESCRIBE TABLE EXTENDED lake.db.t").unwrap_err();
    assert!(!e.to_string().contains("canary-7391"), "{e}");
}

#[test]
fn a_restricted_table_is_not_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    let server = restricted(dir.path(), RESTRICTED);
    let s = writable(&server);
    for sql in [
        "DELETE FROM lake.db.t WHERE id = 2",
        "UPDATE lake.db.t SET name = 'z' WHERE id = 2",
        "MERGE INTO lake.db.t t USING (SELECT 2L AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE",
        "INSERT OVERWRITE TABLE lake.db.t SELECT 9L, 'z'",
        "INSERT INTO lake.db.t REPLACE WHERE id = 2 SELECT 2L, 'z'",
        // Its own rows, masked, would be stored.
        "INSERT INTO lake.db.t SELECT id, name FROM lake.db.t",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivInsufficientPermissions,
            "{sql}: {e}"
        );
        assert!(!e.to_string().contains("XXXXXXXX"), "{sql}: {e}");
    }
    for sql in [
        "ALTER TABLE lake.db.t ADD COLUMN n INT",
        "CALL lake.system.rewrite_data_files(table => 'db.t')",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert!(e.to_string().contains("read restrictions"), "{sql}: {e}");
    }
    assert!(server.seen().iter().all(|r| r.method != "POST"));
}

/// `v <op> c` read two ways: by the expression spec (IEEE numbers, NULL and NaN match no order) and by the
/// reference implementation's order (NULL, then the numbers with `-0.0` before `0.0`, then NaN).
fn both_readings(op: &str, v: Option<f64>, c: f64) -> [bool; 2] {
    let holds = |o: Option<Ordering>| match op {
        "eq" => o == Some(Ordering::Equal),
        "lt" => o == Some(Ordering::Less),
        "lt-eq" => matches!(o, Some(Ordering::Less | Ordering::Equal)),
        "gt" => o == Some(Ordering::Greater),
        "gt-eq" => matches!(o, Some(Ordering::Greater | Ordering::Equal)),
        _ => unreachable!("{op}"),
    };
    let ordered = v.map_or(Ordering::Less, |v| v.total_cmp(&c));
    [
        holds(v.and_then(|v| v.partial_cmp(&c))),
        holds(Some(ordered)),
    ]
}

/// A row shows when every reading of the filter shows it, under `not` too.
#[test]
fn a_filter_over_floats_shows_the_rows_every_reading_shows() {
    let values = [
        None,
        Some(f64::NEG_INFINITY),
        Some(-1.0),
        Some(-0.0),
        Some(0.0),
        Some(1.0),
        Some(f64::NAN),
    ];
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..7));
    let doubles: ArrayRef = Arc::new(Float64Array::from(values.to_vec()));
    let floats: ArrayRef = Arc::new(Float32Array::from_iter([
        None,
        Some(f32::NEG_INFINITY),
        Some(-1.0),
        Some(-0.0),
        Some(0.0),
        Some(1.0),
        Some(f32::NAN),
    ]));
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("id", ids, false),
        ("x", doubles, true),
        ("y", floats, true),
    ])
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let table = write_batch(dir.path(), "db", &batch).unwrap();
    let check = |filter: &str, shows: &dyn Fn(Option<f64>) -> bool| {
        let extra = format!(r#", "read-restrictions": {{"required-row-filter": {filter}}}"#);
        let server = catalog(body(&table, "{}", &extra));
        let s = session(&server, None);
        let mut seen: Vec<i64> = run(&s, "SELECT id FROM lake.db.t")
            .unwrap()
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect();
        seen.sort_unstable();
        let expected: Vec<i64> = (0..)
            .zip(values)
            .filter(|(_, v)| shows(*v))
            .map(|(id, _)| id)
            .collect();
        assert_eq!(seen, expected, "{filter}");
    };
    for field in [2, 3] {
        let column = format!(r#"{{"type": "reference", "id": {field}}}"#);
        for c in [-0.0, 0.0, 1.0] {
            for op in ["eq", "lt", "lt-eq", "gt", "gt-eq"] {
                let test = format!(r#"{{"type": "{op}", "left": {column}, "right": {c:?}}}"#);
                check(&test, &|v| both_readings(op, v, c) == [true; 2]);
                let not = format!(r#"{{"type": "not", "child": {test}}}"#);
                check(&not, &|v| both_readings(op, v, c) == [false; 2]);
                let twice = format!(r#"{{"type": "not", "child": {not}}}"#);
                check(&twice, &|v| both_readings(op, v, c) == [true; 2]);
            }
        }
        for list in [&[-0.0, 1.0][..], &[0.0], &[-0.0, 0.0], &[1.0, 2.0]] {
            let any = |v, of: bool| {
                let found = |way: usize| list.iter().any(|c| both_readings("eq", v, *c)[way]);
                [found(0), found(1)] == [of; 2]
            };
            for (kind, of) in [("in", true), ("not-in", false)] {
                let test =
                    format!(r#"{{"type": "{kind}", "child": {column}, "values": {list:?}}}"#);
                check(&test, &|v| any(v, of));
            }
        }
    }
}
