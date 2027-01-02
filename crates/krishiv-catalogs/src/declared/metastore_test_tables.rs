// SPDX-License-Identifier: Apache-2.0
//! Test tables of the metastore catalogs (`hive`, `glue`): an Iceberg table whose schema the
//! metastore's lower-cased Hive mirror cannot carry, and a Delta table registered as Spark registers
//! one.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::path::Path;

use krishiv_connectors_iceberg::testing::write_table;

/// [`write_table`]'s table after a schema change, as Spark with iceberg-spark-runtime leaves it:
/// `name` renamed `userName`, then `seenAt timestamp` (Iceberg's zone-less timestamp, Spark's
/// `TIMESTAMP_NTZ`) and `point struct<x: int NOT NULL>` added. The rows are the three of
/// `write_table`, the new columns null. Returns the new metadata file's location.
pub(super) fn evolved_iceberg(dir: &Path) -> String {
    let written = write_table(dir).unwrap();
    let mut metadata = written.metadata;
    let schema = serde_json::json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "userName", "required": false, "type": "string"},
            {"id": 3, "name": "seenAt", "required": false, "type": "timestamp"},
            {"id": 4, "name": "point", "required": false, "type": {
                "type": "struct",
                "fields": [{"id": 5, "name": "x", "required": true, "type": "int"}]
            }}
        ]
    });
    metadata["schemas"].as_array_mut().unwrap().push(schema);
    metadata["current-schema-id"] = 1.into();
    metadata["last-column-id"] = 5.into();
    let old = written.metadata_location;
    let at = old.rfind('/').unwrap();
    let location = format!("{}/99999-evolved.metadata.json", &old[..at]);
    let path = location.strip_prefix("file://").unwrap();
    std::fs::write(path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    location
}

/// Changes the schema of [`write_table`]'s table in its metadata file `location`: `name` dropped and
/// a column of the same name and type added, which is another column (field 3) and so null in every
/// row. The snapshot stays as it was.
#[cfg(feature = "hive-session")]
pub(super) fn readd_name(location: &str) {
    let path = location.strip_prefix("file://").unwrap();
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let schema = serde_json::json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 3, "name": "name", "required": false, "type": "string"}
        ]
    });
    metadata["schemas"].as_array_mut().unwrap().push(schema);
    metadata["current-schema-id"] = 1.into();
    metadata["last-column-id"] = 3.into();
    std::fs::write(path, serde_json::to_vec(&metadata).unwrap()).unwrap();
}

/// The query over [`evolved_iceberg`]'s table `table` and what it must return: the Iceberg
/// names (`userName` as written there) and Spark's types for them.
pub(super) const EVOLVED_QUERY: &str = "SELECT id, userName, typeof(seenAt), typeof(point) FROM ";

/// A row of [`EVOLVED_QUERY`]: `id`, `userName` and the two type names.
pub(super) type EvolvedRow = (i64, String, String, String);

/// [`EVOLVED_QUERY`]'s rows.
pub(super) fn evolved_rows() -> Vec<EvolvedRow> {
    ["a", "b", "c"]
        .iter()
        .zip(1..)
        .map(|(n, id)| {
            (
                id,
                (*n).to_owned(),
                "timestamp_ntz".to_owned(),
                "struct<x:int>".to_owned(),
            )
        })
        .collect()
}

/// The rows and result column names of `sql`, four columns: a long, then three strings.
pub(super) fn evolved_result(
    s: &krishiv_session::Session,
    sql: &str,
) -> (Vec<String>, Vec<EvolvedRow>) {
    use arrow_array::cast::AsArray as _;
    use arrow_array::types::Int64Type;
    let batches = futures::executor::block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    let names = batches
        .first()
        .map(|b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        })
        .unwrap_or_default();
    let mut rows = Vec::new();
    for b in &batches {
        let text = |i: usize, r: usize| {
            let c = b.column(i);
            c.as_string_view_opt()
                .map(|v| v.value(r).to_owned())
                .or_else(|| c.as_string_opt::<i32>().map(|v| v.value(r).to_owned()))
                .unwrap()
        };
        for r in 0..b.num_rows() {
            rows.push((
                b.column(0).as_primitive::<Int64Type>().value(r),
                text(1, r),
                text(2, r),
                text(3, r),
            ));
        }
    }
    rows.sort();
    (names, rows)
}

/// A Delta table of two columns `id long, name string` and two rows `(1, a), (2, b)` under `dir`,
/// its log written as delta-spark writes commit 0.
#[cfg(feature = "hive-session")]
pub(super) fn delta_table(dir: &Path) {
    use super::delta_test_tables::{PLAIN, write_log, write_rows};
    let file = write_rows(dir);
    write_log(dir, &file, PLAIN, "{}");
}
