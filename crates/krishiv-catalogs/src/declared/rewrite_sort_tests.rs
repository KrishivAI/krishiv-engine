// SPDX-License-Identifier: Apache-2.0
//! `rewrite_data_files` with `strategy`, `sort_order` and `where` against real Spark: every case
//! of `tests/fixtures/iceberg-1.12.0/rewrite_sort.json` (Spark 4.1.4 + Iceberg 1.12.0,
//! `tests/scripts/gen_iceberg_rewrite_sort_goldens.py`) run as SQL through a declared REST
//! catalog: the table built by the same three inserts, the order declared after them, one
//! `CALL`, then the live files with their sort order ids and the rows of each in file order.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{LiveFile, live_files, write_table};
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use serde_json::{Value, json};

use super::write_tests::{Lake, catalog};
use crate::iceberg_rest::test_server::Server;

/// The table of the goldens, empty: `id int, s string, p string, d double`.
fn metadata(location: &str, partitioned: bool) -> Value {
    let field = |id: i32, name: &str, ty: &str| json!({"id": id, "name": name, "required": false, "type": ty});
    let fields = if partitioned {
        json!([{"source-id": 3, "field-id": 1000, "name": "p", "transform": "identity"}])
    } else {
        json!([])
    };
    json!({
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 0,
        "last-column-id": 4,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            field(1, "id", "int"), field(2, "s", "string"), field(3, "p", "string"), field(4, "d", "double"),
        ]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": fields}],
        "last-partition-id": if partitioned { 1000 } else { 999 },
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "snapshots": [],
    })
}

/// Iceberg's sort order 1 for the `ALTER TABLE .. WRITE ..` texts of the goldens.
fn declared_order(alter: &str) -> Value {
    let field = |id: i32, direction: &str, nulls: &str| json!({"source-id": id, "transform": "identity", "direction": direction, "null-order": nulls});
    let fields = match alter {
        "WRITE ORDERED BY s DESC NULLS LAST, id" => {
            json!([
                field(2, "desc", "nulls-last"),
                field(1, "asc", "nulls-first")
            ])
        }
        "WRITE LOCALLY ORDERED BY id DESC" => json!([field(1, "desc", "nulls-last")]),
        "WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id" => {
            json!([field(1, "asc", "nulls-first")])
        }
        other => panic!("an order the fixture did not have: {other}"),
    };
    json!({"order-id": 1, "fields": fields})
}

struct Table {
    _dir: tempfile::TempDir,
    _server: Server,
    lake: Arc<Mutex<Lake>>,
    s: Session,
}

impl Table {
    fn new(partitioned: bool, inserts: &[&str], alter: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        table.metadata = metadata(&table.location, partitioned);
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
        for values in inserts {
            sql(&s, &format!("INSERT INTO lake.db.t VALUES {values}")).unwrap();
        }
        if let Some(alter) = alter {
            let mut lake = lake.lock().unwrap();
            lake.metadata["sort-orders"]
                .as_array_mut()
                .unwrap()
                .push(declared_order(alter));
            lake.metadata["default-sort-order-id"] = json!(1);
        }
        sql(&s, "REFRESH TABLE lake.db.t").unwrap();
        Self {
            _dir: dir,
            _server: server,
            lake,
            s,
        }
    }

    fn files(&self) -> Vec<LiveFile> {
        live_files(&self.lake.lock().unwrap().metadata).unwrap()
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

/// A live file of either side: its sort order id and its `id` values, in file order when
/// `ordered`.
fn shown(order: i64, mut ids: Vec<Option<i64>>, ordered: bool) -> (i64, Vec<Option<i64>>) {
    if !ordered {
        ids.sort_unstable();
    }
    (order, ids)
}

/// What Krishiv refuses that Spark runs or fails in its own way, with what its error names.
fn refused(name: &str) -> Option<&'static str> {
    Some(match name {
        "zorder.two" | "zorder.one" | "zorder.mixed" | "zorder.unknown-column" => "zorder",
        "where.subquery" => "subquery",
        // Spark fails the first in its filter translation, the second on a field of its own.
        "where.nan" => "Cannot convert Spark filter",
        "where.udf" => "Cannot parse predicates in where option: my_udf(id)",
        _ => return None,
    })
}

/// The part of Spark's text the error must hold. Catalyst's form of a filter is not ours.
fn wanted(message: &str) -> String {
    if message.starts_with("Cannot convert Spark filter") {
        return "Cannot convert Spark filter".to_owned();
    }
    let from = message.find("'c.db.t").map_or(message.len(), |i| i + 1);
    match message[from..].find('\'') {
        Some(end) => format!("{}lake.db.t{}", &message[..from], &message[from + end..]),
        None => message.to_owned(),
    }
}

#[test]
fn every_recorded_rewrite_is_sparks() {
    let golden: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/iceberg-1.12.0/rewrite_sort.json"
    ))
    .unwrap();
    let inserts: Vec<&str> = golden["inserts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    let cases = golden["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 75);
    let mut wrong = Vec::new();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let t = Table::new(
            case["partitioned"].as_bool().unwrap(),
            &inserts,
            case["alter"].as_str(),
        );
        let before = t.files().len();
        let got = t.rewrite(case["args"].as_str().unwrap());
        let error = case["error"]["message"].as_str().map(wanted);
        if let Some(text) = refused(name).map(str::to_owned).or(error) {
            match got {
                Err(e) if e.to_string().contains(&text) => {}
                other => wrong.push(format!("{name}: want {text:?}, got {other:?}")),
            }
            assert_eq!(
                t.files().len(),
                before,
                "{name}: a refused call changes nothing"
            );
            continue;
        }
        let got = match got {
            Ok(row) => row,
            Err(e) => {
                wrong.push(format!("{name}: {e}"));
                continue;
            }
        };
        for (column, want) in case["result"].as_object().unwrap() {
            if got.get(column) != want.as_i64().as_ref() {
                wrong.push(format!(
                    "{name}: {column} want {want}, got {:?}",
                    got.get(column)
                ));
            }
        }
        // Rows of an unsorted rewrite have no order of their own; ties of a double key neither.
        let args = case["args"].as_str().unwrap();
        let ordered = case["alter"].is_string() || args.contains("sort_order");
        let mut files: Vec<_> = t
            .files()
            .iter()
            .map(|f| {
                let ids = f.rows.iter().map(|r| r.map(i64::from)).collect();
                shown(i64::from(f.sort_order_id), ids, ordered)
            })
            .collect();
        let mut want: Vec<_> = case["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                let ids = f["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r[0].as_i64())
                    .collect();
                shown(f["sort_order_id"].as_i64().unwrap(), ids, ordered)
            })
            .collect();
        // Row identity first, before ties are made equal below.
        let mut got_ids: Vec<_> = files.iter().flat_map(|(_, ids)| ids.clone()).collect();
        let mut want_ids: Vec<_> = want.iter().flat_map(|(_, ids)| ids.clone()).collect();
        got_ids.sort_unstable();
        want_ids.sort_unstable();
        assert_eq!(got_ids, want_ids, "{name}: the rows differ");
        if name.starts_with("order.double") {
            // -0.0 and 0.0 (ids 3 and null) are one key value.
            for (_, ids) in files.iter_mut().chain(&mut want) {
                for id in ids.iter_mut().filter(|id| **id == Some(3)) {
                    *id = None;
                }
            }
        }
        if name == "order.truncate" {
            // Ids 4 and 7 tie on both keys (`truncate(4, id)` and `s`): Spark does not define
            // their order, and ours follows how many drivers sort.
            for (_, ids) in files.iter_mut().chain(&mut want) {
                for id in ids.iter_mut().filter(|id| **id == Some(7)) {
                    *id = Some(4);
                }
            }
        }
        files.sort();
        want.sort();
        if files != want {
            wrong.push(format!("{name}: want {want:?}, got {files:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A sorted group split into several files: each is sorted and no two overlap, however many
/// drivers read and sort.
#[test]
fn the_files_of_a_sorted_group_do_not_overlap() {
    let values = |from: i64| {
        let rows: Vec<String> = (0..20_000)
            .map(|i| {
                let id = (i * 7919 + from) % 40_009;
                format!("{id}")
            })
            .collect();
        format!(
            "SELECT CAST(id AS INT), repeat('x', 20), 'x', 0.0D FROM VALUES ({}) AS v(id)",
            rows.join("), (")
        )
    };
    let t = Table::new(false, &[], None);
    for from in [0, 11] {
        sql(&t.s, &format!("INSERT INTO lake.db.t {}", values(from))).unwrap();
    }
    let row = t
        .rewrite(
            "sort_order => 'id', options => map('rewrite-all', 'true', \
             'target-file-size-bytes', '20000')",
        )
        .unwrap();
    let files = t.files();
    assert!(files.len() > 2, "{} files", files.len());
    assert_eq!(
        row["added_data_files_count"],
        i64::try_from(files.len()).unwrap()
    );
    let mut got: Vec<_> = files.iter().flat_map(|f| f.rows.iter().copied()).collect();
    let mut expected: Vec<_> = [0_i64, 11]
        .iter()
        .flat_map(|from| {
            (0..20_000_i64).map(move |i| Some(i32::try_from((i * 7919 + from) % 40_009).unwrap()))
        })
        .collect();
    got.sort_unstable();
    expected.sort_unstable();
    assert_eq!(got, expected, "the rows differ from the inserts");
    let mut ranges = Vec::new();
    for f in &files {
        assert!(f.rows.is_sorted(), "{} is not sorted", f.location);
        ranges.push((f.rows[0], *f.rows.last().unwrap()));
    }
    ranges.sort_unstable();
    for pair in ranges.windows(2) {
        assert!(pair[0].1 <= pair[1].0, "{ranges:?}");
    }
    assert_eq!(files.iter().map(|f| f.rows.len()).sum::<usize>(), 40_000);
}

/// Text that is no expression by itself cannot become one between the parentheses `where` is
/// read in.
#[test]
fn where_text_stays_inside_its_filter() {
    let t = Table::new(false, &["(1, 'a', 'x', 0.0D)"], None);
    for text in ["id = 1) OR (id = 2", "true) UNION (SELECT 1", "id = 1 x"] {
        let e = t.rewrite(&format!("where => '{text}'")).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivIcebergProcedureArgument);
        assert!(
            e.to_string()
                .contains(&format!("Cannot parse predicates in where option: {text}")),
            "{e}"
        );
    }
}
