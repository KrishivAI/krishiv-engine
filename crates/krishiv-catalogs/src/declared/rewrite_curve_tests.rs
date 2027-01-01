// SPDX-License-Identifier: Apache-2.0
//! `rewrite_data_files` with `zorder(..)` and `hilbert(..)` against real Spark: every case of
//! `tests/fixtures/iceberg-1.12.0/rewrite_curve.json` (Spark 4.1.0 + Iceberg 1.12.0,
//! `tests/scripts/gen_iceberg_rewrite_curve_goldens.py`) run as SQL through a declared REST
//! catalog: the table built by the same inserts, one `CALL`, then the live files with their
//! sort order ids and the `id` of each row in file order.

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

/// `(sort order id, the ids of its rows in file order)` of a live file.
type File = (i64, Vec<Option<i64>>);

/// Iceberg's type of a column type of the goldens; `next` is the next free field id.
fn iceberg_type(ty: &str, next: &mut i32) -> Value {
    let mut id = || {
        *next += 1;
        *next - 1
    };
    match ty {
        "int" | "boolean" | "float" | "double" | "string" | "binary" | "date" => json!(ty),
        "bigint" => json!("long"),
        "timestamp" => json!("timestamptz"),
        "timestamp_ntz" => json!("timestamp"),
        "decimal(5,2)" => json!("decimal(5, 2)"),
        "struct<a:int>" => json!({"type": "struct", "fields": [
            {"id": id(), "name": "a", "required": false, "type": "int"},
        ]}),
        "array<int>" => json!({
            "type": "list", "element-id": id(), "element-required": false, "element": "int",
        }),
        other => panic!("a type the goldens did not have: {other}"),
    }
}

/// The empty table of `columns` (`name type, ..`), partitioned by `by`.
fn metadata(location: &str, columns: &str, by: Option<&str>) -> Value {
    // `decimal(5,2)` holds the only comma that is not followed by a space.
    let columns: Vec<_> = columns
        .split(", ")
        .map(|c| c.split_once(' ').unwrap())
        .collect();
    let mut next = i32::try_from(columns.len()).unwrap() + 1;
    let fields: Vec<_> = (1..)
        .zip(&columns)
        .map(|(id, (name, ty))| {
            json!({"id": id, "name": name, "required": false, "type": iceberg_type(ty, &mut next)})
        })
        .collect();
    json!({
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 0,
        "last-column-id": next - 1,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": fields}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": by.map_or(json!([]), spec_fields)}],
        "last-partition-id": if by.is_some() { 1000 } else { 999 },
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "snapshots": [],
    })
}

/// The partition fields of the table `numbers` for `PARTITIONED BY (by)`.
fn spec_fields(by: &str) -> Value {
    match by {
        "p" => json!([{"source-id": 6, "field-id": 1000, "name": "p", "transform": "identity"}]),
        "bucket(2, id)" => json!([
            {"source-id": 1, "field-id": 1000, "name": "id_bucket", "transform": "bucket[2]"},
        ]),
        other => panic!("a partitioning the goldens did not have: {other}"),
    }
}

/// What the `ALTER TABLE t ..` texts of the goldens do to the metadata.
fn alter(metadata: &mut Value, text: &str) {
    let mut push = |list: &str, default: &str, new: Value| {
        metadata[list].as_array_mut().unwrap().push(new);
        metadata[default] = json!(1);
    };
    match text {
        "WRITE ORDERED BY id" => push(
            "sort-orders",
            "default-sort-order-id",
            json!({"order-id": 1, "fields": [
                {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"},
            ]}),
        ),
        "ADD PARTITION FIELD p" => {
            push(
                "partition-specs",
                "default-spec-id",
                json!({"spec-id": 1, "fields": spec_fields("p")}),
            );
            metadata["last-partition-id"] = json!(1000);
        }
        other => panic!("a change the goldens did not have: {other}"),
    }
}

struct Table {
    _dir: tempfile::TempDir,
    _server: Server,
    lake: Arc<Mutex<Lake>>,
    s: Session,
}

impl Table {
    fn new(golden: &Value, case: &Value) -> Self {
        Self::with_config(golden, case, &[])
    }

    fn with_config(golden: &Value, case: &Value, config: &[(&str, &str)]) -> Self {
        let wanted = &golden["tables"][case["table"].as_str().unwrap()];
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        table.metadata = metadata(
            &table.location,
            wanted["columns"].as_str().unwrap(),
            case["by"].as_str(),
        );
        let (server, lake) = catalog(&table, &[]);
        let s = super::read_tests::session_with(
            DeclMode::Embedded,
            &[
                ("krishiv.catalog.lake.type", "iceberg-rest"),
                ("krishiv.catalog.lake.uri", server.base.as_str()),
                ("krishiv.catalog.lake.storage", "allowed-prefixes"),
                ("krishiv.catalog.lake.option.write", "true"),
            ],
            config,
        );
        sql(&s, "SET spark.sql.session.timeZone=UTC").unwrap();
        for values in wanted["inserts"].as_array().unwrap() {
            let values = values.as_str().unwrap();
            sql(&s, &format!("INSERT INTO lake.db.t VALUES {values}")).unwrap();
        }
        if let Some(text) = case["alter"].as_str() {
            alter(&mut lake.lock().unwrap().metadata, text);
        }
        sql(&s, "REFRESH TABLE lake.db.t").unwrap();
        if let Some(conf) = case["conf"].as_array() {
            let (key, value) = (conf[0].as_str().unwrap(), conf[1].as_str().unwrap());
            sql(&s, &format!("SET {key}={value}")).unwrap();
        }
        Self {
            _dir: dir,
            _server: server,
            lake,
            s,
        }
    }

    fn files(&self) -> Vec<File> {
        let mut files: Vec<_> = live_files(&self.lake.lock().unwrap().metadata)
            .unwrap()
            .iter()
            .map(|f| {
                let ids = f.rows.iter().map(|r| r.map(i64::from)).collect();
                (i64::from(f.sort_order_id), ids)
            })
            .collect();
        files.sort();
        files
    }

    fn rewrite(&self, args: &str) -> Result<BTreeMap<String, i64>, KrishivError> {
        use arrow_array::cast::AsArray;
        let batches = sql(
            &self.s,
            &format!("CALL lake.system.rewrite_data_files(table => 'db.t', {args})"),
        )?;
        let b = batches.iter().find(|b| b.num_rows() > 0).unwrap();
        Ok(b.schema()
            .fields()
            .iter()
            .zip(b.columns())
            .map(|(f, c)| {
                let c = c.as_primitive::<arrow_array::types::Int64Type>();
                (f.name().clone(), c.value(0))
            })
            .collect())
    }
}

fn sql(s: &Session, text: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(text).await?.collect().await })
}

/// The files Spark left, as [`Table::files`] gives ours.
fn spark_files(case: &Value) -> Vec<File> {
    let mut files: Vec<_> = case["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            let ids = f["ids"].as_array().unwrap();
            (
                f["sort_order_id"].as_i64().unwrap(),
                ids.iter().map(Value::as_i64).collect(),
            )
        })
        .collect();
    files.sort();
    files
}

/// The rows of `numbers` whose `zorder(id, l)` keys are equal in their first 10 bytes: only sign and high bytes are
/// left there. Spark leaves them in the order its shuffle blocks arrive, which changed between two recordings.
const TIED: [Option<i64>; 5] = [Some(1), Some(4), Some(6), Some(7), Some(8)];

/// Puts each run of [`TIED`] rows in id order; every other row, and the place of the run, stays as it is.
fn settle_ties(files: &mut [File]) {
    for (_, ids) in files {
        for run in ids.chunk_by_mut(|a, b| TIED.contains(a) && TIED.contains(b)) {
            run.sort_unstable();
        }
    }
}

/// What differs from Spark in `case`, empty when nothing does.
fn differences(golden: &Value, case: &Value) -> Vec<String> {
    let t = Table::new(golden, case);
    let before = t.files();
    let got = t.rewrite(case["args"].as_str().unwrap());
    if let Some(text) = case["error"]["message"].as_str() {
        // The table is `c.db.t` in the goldens.
        let text = text.replace("'c.db.t", "'lake.db.t");
        let mut wrong = Vec::new();
        match got {
            Err(e) if e.to_string().contains(&text) => {}
            other => wrong.push(format!("want {text:?}, got {other:?}")),
        }
        if t.files() != before {
            wrong.push("a refused call changed the table".to_owned());
        }
        return wrong;
    }
    let got = match got {
        Ok(row) => row,
        Err(e) => return vec![e.to_string()],
    };
    let mut wrong = Vec::new();
    for (column, want) in case["result"].as_object().unwrap() {
        if got.get(column) != want.as_i64().as_ref() {
            wrong.push(format!("{column} want {want}, got {:?}", got.get(column)));
        }
    }
    let (mut files, mut want) = (t.files(), spark_files(case));
    if matches!(
        case["name"].as_str(),
        Some(
            "zorder.options.max-size.8"
                | "zorder.options.max-size.9"
                | "zorder.options.max-size.10"
        )
    ) {
        settle_ties(&mut files);
        settle_ties(&mut want);
    }
    if files != want {
        wrong.push(format!("want {want:?}, got {files:?}"));
    }
    wrong
}

#[test]
fn every_recorded_curve_rewrite_is_sparks() {
    let golden: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/iceberg-1.12.0/rewrite_curve.json"
    ))
    .unwrap();
    let cases = golden["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 124);
    let wrong: Vec<_> = cases
        .iter()
        .flat_map(|case| {
            let name = case["name"].as_str().unwrap();
            differences(&golden, case)
                .into_iter()
                .map(move |d| format!("{name}: {d}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The keys of a curve count against the memory limit: wide text keys fail the call, and the
/// table keeps its files.
#[test]
fn curve_keys_beyond_the_memory_limit_are_refused() {
    let golden = json!({"tables": {"t": {
        "columns": "id int, s string",
        "inserts": ["(1, 'a'), (2, 'b')", "(3, 'c')"],
    }}});
    let t = Table::with_config(
        &golden,
        &json!({"table": "t"}),
        &[("krishiv.memory.limit", "64m")],
    );
    let before = t.files();
    let e = t
        .rewrite(
            "strategy => 'sort', sort_order => 'zorder(id, s)', options => map('rewrite-all', \
             'true', 'var-length-contribution', '100000000', 'max-output-size', '100000000')",
        )
        .unwrap_err();
    assert_eq!(e.error_class().name(), "UNABLE_TO_ACQUIRE_MEMORY", "{e}");
    // The keys' own request: each row's two key columns, its interleaved key twice and a view.
    // The sort after them asks for less, and only once they are allocated.
    let row = 100_000_008_u64 + 2 * 100_000_000 + 16;
    let of_keys = (1..=3).any(|rows| e.to_string().contains(&format!(" {} bytes", rows * row)));
    assert!(of_keys, "{e}");
    assert_eq!(t.files(), before);
}
