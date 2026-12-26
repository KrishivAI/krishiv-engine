// SPDX-License-Identifier: Apache-2.0
//! `register_table` against Spark 4.1.0 with Iceberg 1.12.0
//! (`tests/fixtures/iceberg-1.12.0/register-table/`): the result row of each registered metadata
//! file, and the texts for `NULL` and empty arguments.

use std::path::PathBuf;

use iceberg::spec::TableMetadata;
use krishiv_plan::procedure::ProcedureValue;
use serde_json::Value;

use super::maintenance::register::{Registered, metadata_file};
use super::maintenance::table_argument;

fn fixture(name: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-1.12.0/register-table")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn golden() -> Value {
    serde_json::from_slice(&fixture("register-table-spark-4.1.0.json")).unwrap()
}

#[test]
fn each_metadata_file_gives_sparks_result_row() {
    let golden = golden();
    let mut rows = 0;
    let mut errors = 0;
    for (scenario, want) in golden.as_object().unwrap() {
        if scenario == "arguments" {
            continue;
        }
        let meta: TableMetadata =
            serde_json::from_slice(&fixture(&format!("metadata/{scenario}.json"))).unwrap();
        let got = Registered::of(&meta);
        let call = &want["call"];
        if call.get("error").is_some() {
            // Java's `Long.parseLong(null)`; the table is registered all the same.
            assert_eq!(call["error"]["message"], "Cannot parse null string");
            assert!(want["after"]["rows"].is_array(), "{scenario}");
            let e = got.unwrap_err().to_string();
            let key = match scenario.as_str() {
                "no_total_records" => "total-records",
                "no_total_data_files" => "total-data-files",
                other => panic!("{other} has no known error"),
            };
            assert!(e.contains(&format!("no valid {key}: null")), "{e}");
            errors += 1;
            continue;
        }
        let got = got.unwrap();
        let row = call["rows"][0].as_array().unwrap();
        // The generator writes the current snapshot's id, new in every run, as `CURRENT`.
        let snapshot = (row[0] == "CURRENT").then(|| meta.current_snapshot_id().unwrap());
        assert_eq!(got.snapshot_id, snapshot, "{scenario}");
        assert_eq!(got.records, row[1].as_i64(), "{scenario}");
        assert_eq!(got.data_files, row[2].as_i64(), "{scenario}");
        rows += 1;
    }
    assert_eq!((rows, errors), (7, 2));
}

#[test]
fn null_and_empty_arguments_have_sparks_texts() {
    let golden = golden();
    let text = |call: &str| {
        let sql = format!("CALL mem.system.register_table({call})");
        let probe = golden["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["sql"] == sql.as_str())
            .unwrap_or_else(|| panic!("no probe {sql}"));
        probe["error"]["message"].as_str().unwrap().to_owned()
    };
    let string = |s: &str| ProcedureValue::String(s.to_owned());
    for (call, table) in [
        ("'', '$f'", string("")),
        ("NULL, '$f'", ProcedureValue::Null),
    ] {
        let e = table_argument("register_table", &[table, string("f")]).unwrap_err();
        assert!(e.to_string().contains(&text(call)), "{e}");
    }
    for (call, file) in [
        ("'ns.t', ''", string("")),
        ("'ns.t', NULL", ProcedureValue::Null),
    ] {
        let e = metadata_file(&[string("ns.t"), file]).unwrap_err();
        assert!(e.to_string().contains(&text(call)), "{e}");
    }
}
