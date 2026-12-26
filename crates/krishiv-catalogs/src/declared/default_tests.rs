// SPDX-License-Identifier: Apache-2.0
//! Column defaults of an Iceberg format v3 table through a declared REST catalog: rows older than
//! the column read its `initial-default`, an `INSERT` that omits it stores its `write-default`.
//! Spark's answers for the reads: `tests/fixtures/iceberg-1.12.0/defaults`.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use serde_json::json;

use super::write_tests::catalog;

fn sql(s: &Session, text: &str) -> Vec<arrow_array::RecordBatch> {
    block_on(async { s.sql(text).await?.collect().await }).unwrap_or_else(|e| panic!("{text}: {e}"))
}

/// The rows of a query of `BIGINT` columns.
fn longs(s: &Session, text: &str) -> Vec<Vec<Option<i64>>> {
    sql(s, text)
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|row| {
                b.columns()
                    .iter()
                    .map(|c| {
                        let c = c.as_primitive::<Int64Type>();
                        arrow_array::Array::is_valid(c, row).then(|| c.value(row))
                    })
                    .collect()
            })
        })
        .collect()
}

#[test]
fn an_omitted_column_stores_the_write_default() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = write_table(dir.path()).unwrap();
    let id = json!({"id": 1, "name": "id", "required": false, "type": "int"});
    table.metadata = json!({
        "format-version": 3,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": table.location,
        "last-sequence-number": 0,
        "next-row-id": 0,
        "last-updated-ms": 0,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [id]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "snapshots": [],
    });
    let (server, lake) = catalog(&table, &[]);
    let s = super::read_tests::session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    );
    // The defaults of a `timestamptz` are instants: the session's zone must not move them.
    sql(&s, "SET spark.sql.session.timeZone = Asia/Kolkata");
    sql(&s, "INSERT INTO lake.db.t VALUES (1)");
    {
        let mut lake = lake.lock().unwrap();
        lake.metadata["schemas"].as_array_mut().unwrap().push(
            json!({"type": "struct", "schema-id": 1, "fields": [
                id,
                {"id": 2, "name": "c", "required": false, "type": "int",
                 "initial-default": 10, "write-default": 11},
                {"id": 3, "name": "ts", "required": false, "type": "timestamptz",
                 "initial-default": "1970-01-01T00:00:01.500000+00:00",
                 "write-default": "1970-01-01T00:00:02.500000+00:00"},
                {"id": 4, "name": "w", "required": false, "type": "int", "write-default": 5},
            ]}),
        );
        lake.metadata["current-schema-id"] = json!(1);
        lake.metadata["last-column-id"] = json!(4);
    }
    sql(&s, "REFRESH TABLE lake.db.t");
    sql(&s, "INSERT INTO lake.db.t (id) VALUES (2)");
    sql(&s, "INSERT INTO lake.db.t VALUES (3, DEFAULT, NULL, 7)");
    let all = "SELECT CAST(id AS BIGINT), CAST(c AS BIGINT), unix_micros(ts), CAST(w AS BIGINT) FROM lake.db.t";
    assert_eq!(
        longs(&s, &format!("{all} ORDER BY id")),
        [
            // Written before the columns: the initial defaults, and NULL where there is none.
            vec![Some(1), Some(10), Some(1_500_000), None],
            vec![Some(2), Some(11), Some(2_500_000), Some(5)],
            vec![Some(3), Some(11), None, Some(7)],
        ]
    );
    assert_eq!(
        longs(&s, "SELECT CAST(id AS BIGINT) FROM lake.db.t WHERE c = 10"),
        [vec![Some(1)]]
    );
}
